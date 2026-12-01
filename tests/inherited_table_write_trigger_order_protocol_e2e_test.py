#!/usr/bin/env python3
"""Match PostgreSQL's event sequence and verify the real writes made by each trigger."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, sock, reference):
    wire = Wire(client, sock)
    checks = Checks(client)
    def q(sql, tag=None, rows=(), **options):
        checks.query(wire, sql, tag, rows, **options)

    table_ids = (("trigger_shipments", (1, 2)), ("trigger_daily", (3, 4)))
    for sql, tag in (
        ("CREATE TABLE trigger_shipments(id int,qty int)", "CREATE TABLE"),
        ("CREATE TABLE trigger_daily(note text,qty int,id int)", "CREATE TABLE"),
        ("ALTER TABLE trigger_daily INHERIT trigger_shipments", "ALTER TABLE"),
        ("INSERT INTO trigger_shipments VALUES(1,10),(2,20)", "INSERT 0 2"),
        ("INSERT INTO trigger_daily VALUES('three',30,3),('four',40,4)", "INSERT 0 2"),
        ("CREATE TABLE trigger_audit(seq bigserial,event text,row_id int,old_qty int,new_qty int)", "CREATE TABLE"),
    ):
        q(sql, tag)
    # The local trigger dispatcher supports an ordinary function with the
    # same bound OLD/NEW and TG_* inputs. Its return type is not the PG-only
    # trigger pseudo-type. The action's writes and assertions are identical.
    rettype = "trigger" if reference else "integer"
    result = ("RETURN NULL;", "RETURN OLD;", "RETURN NEW;") if reference else ("RETURN 0;",) * 3
    q(f"""CREATE FUNCTION capture_trigger_order() RETURNS {rettype} AS $body$
        BEGIN
            IF TG_LEVEL='STATEMENT' THEN
                INSERT INTO trigger_audit(event,row_id,old_qty,new_qty) VALUES(TG_NAME,NULL,NULL,NULL);
                {result[0]}
            ELSIF TG_OP='DELETE' THEN
                INSERT INTO trigger_audit(event,row_id,old_qty,new_qty)
                    VALUES(TG_NAME,OLD.id,OLD.qty,NULL);
                {result[1]}
            ELSE
                INSERT INTO trigger_audit(event,row_id,old_qty,new_qty)
                    VALUES(TG_NAME,OLD.id,OLD.qty,NEW.qty);
                {result[2]}
            END IF;
        END;
        $body$ LANGUAGE plpgsql""", "CREATE FUNCTION")
    def name(table, event, phase, suffix):
        return "_".join((table, event.lower(), phase.lower(), suffix))

    for table, _ in table_ids:
        for event in ("UPDATE", "DELETE"):
            for phase in ("BEFORE", "AFTER"):
                marker = name(table, event, phase, "statement")
                action = "EXECUTE FUNCTION capture_trigger_order()"
                q(f"CREATE TRIGGER {marker} {phase} {event} ON {table} FOR EACH STATEMENT {action}",
                  "CREATE TRIGGER")
                # Add the z trigger first to distinguish declaration order
                # from the order in which both triggers run for each row.
                for letter in ("z", "a"):
                    conditional = phase == "AFTER" and letter == "z"
                    condition = (f"WHEN ({'NEW' if event == 'UPDATE' else 'OLD'}.id > 2) "
                                 if conditional else "")
                    marker = name(table, event, phase, letter)
                    q(f"CREATE TRIGGER {marker} {phase} {event} ON {table} FOR EACH ROW {condition}{action}",
                      "CREATE TRIGGER")
    audit = "SELECT event,row_id,old_qty,new_qty FROM trigger_audit ORDER BY seq"
    audit_fields = [("event", 25), ("row_id", 23), ("old_qty", 23), ("new_qty", 23)]
    target = "SELECT id,qty FROM trigger_shipments ORDER BY id"
    initial = [(i, i * 10) for i in range(1, 5)]
    for event in ("UPDATE", "DELETE"):
        command = ("UPDATE trigger_shipments SET qty=qty+1" if event == "UPDATE"
                   else "DELETE FROM trigger_shipments")
        for fmt, matches in ((None, False), (None, True), (0, True), (1, True)):
            q("BEGIN", "BEGIN", ready=b"T")
            expected = [(name(table_ids[0][0], event, "BEFORE", "statement"), None, None, None)]
            if matches:
                for phase in ("BEFORE", "AFTER"):
                    for table, ids in table_ids:
                        for i in ids:
                            for letter in ("a", "z"):
                                if phase == "AFTER" and letter == "z" and i <= 2:
                                    continue
                                expected.append((name(table, event, phase, letter), i, i * 10,
                                                 i * 10 + 1 if event == "UPDATE" else None))
            expected.append((name(table_ids[0][0], event, "AFTER", "statement"), None, None, None))
            returned = [(i, qty + (event == "UPDATE")) for i, qty in initial] if matches else []
            q(command + " WHERE " + ("id<5" if matches else "id=99") + " RETURNING id,qty",
              f"{event} {len(returned)}", returned, fields=[("id", 23), ("qty", 23)],
              fmt=fmt, ready=b"T", unordered=True)
            q(audit, f"SELECT {len(expected)}", expected, fields=audit_fields, ready=b"T")
            stored = returned if matches and event == "UPDATE" else [] if matches else initial
            q(target, f"SELECT {len(stored)}", stored, ready=b"T")
            q("ROLLBACK", "ROLLBACK")
            q(audit, "SELECT 0", [], fields=audit_fields)
            q(target, "SELECT 4", initial)
    q("DROP TABLE trigger_daily,trigger_shipments,trigger_audit", "DROP TABLE")
    q("DROP FUNCTION capture_trigger_order()", "DROP FUNCTION")
    print(f"[INHERITED TRIGGER ORDER] {checks.cases} checks passed", flush=True)


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
        exercise(client, sock, reference)


if __name__ == "__main__":
    main()
