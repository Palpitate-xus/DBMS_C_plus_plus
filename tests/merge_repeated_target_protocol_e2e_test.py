#!/usr/bin/env python3
"""Repeated MERGE candidates consume a target only after a physical write."""

import socket
import sys

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import wait_for_merge_row_lock
from session_setting_functions_protocol_e2e_test import Wire


def set_reference_join_order(wire, reference):
    if reference:
        # Preserve the ordered VALUES input as the driving relation of the join.
        wire.command("SET enable_hashjoin=off", "SET")
        wire.command("SET enable_mergejoin=off", "SET")


def mutations(wire, client, server):
    q = wire.command
    q("CREATE TABLE stock(id int PRIMARY KEY, units int NOT NULL)", "CREATE TABLE")
    q("INSERT INTO stock VALUES(1,10),(2,20),(3,30),(4,40),(5,50)", "INSERT 0 5")
    q("CREATE TABLE attempted(id int,amount int)", "CREATE TABLE")
    q("CREATE TABLE audit(seq bigserial,kind text,n int,total int)", "CREATE TABLE")
    for name in ("trigger_calls", "returned", "assignment"):
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")
    q("""CREATE FUNCTION skip_rows() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          PERFORM nextval('trigger_calls');
          INSERT INTO attempted VALUES(OLD.id,NEW.units);
          IF NEW.units < 0 THEN RETURN NULL; END IF;
          RETURN NEW;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER skip_rows BEFORE UPDATE ON stock FOR EACH ROW EXECUTE FUNCTION skip_rows()", "CREATE TRIGGER")
    for action, image in (("update", "new"), ("delete", "old")):
        q(f"""CREATE FUNCTION record_{action}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
              INSERT INTO audit(kind,n,total) SELECT '{action}',count(*)::int,sum(units)::int FROM changed;
              RETURN NULL;
            END $$""", "CREATE FUNCTION")
        q(f"CREATE TRIGGER record_{action} AFTER {action} ON stock REFERENCING {image} TABLE AS changed "
          f"FOR EACH STATEMENT EXECUTE FUNCTION record_{action}()", "CREATE TRIGGER")

    def merge(values):
        return (f"MERGE INTO stock t USING (SELECT * FROM (VALUES {values}) src(k,n,ord) ORDER BY ord) s ON t.id=s.k "
                "WHEN MATCHED AND s.n=99 THEN DELETE "
                "WHEN MATCHED THEN UPDATE SET units=CASE WHEN s.n=-8 THEN nextval('assignment')::int ELSE s.n END "
                "RETURNING t.id,t.units,s.ord,merge_action(),nextval('returned') AS result_call")

    def counters(trigger_calls, return_calls):
        wire.query("SELECT currval('trigger_calls')", rows=[(str(trigger_calls),)])
        if return_calls:
            wire.query("SELECT currval('returned')", rows=[(str(return_calls),)])
        else:
            wire.query("SELECT currval('returned')", tag=None, state="55000")

    result_fields = [("id", 23), ("units", 23), ("ord", 23), ("merge_action", 25), ("result_call", 20)]
    wire.query(merge("(1,-1,1),(1,-2,2)"), tag="MERGE 0", fields=result_fields)
    counters(2, 0)
    wire.query(merge("(2,-1,1),(2,21,2)"), tag="MERGE 1", fields=result_fields,
               rows=[("2", "21", "2", "UPDATE", "1")])
    counters(4, 1)
    wire.query(merge("(3,31,1),(3,-8,2)"), tag=None, state="21000")
    counters(5, 2)
    wire.query("SELECT currval('assignment')", rows=[("1",)])
    wire.query(merge("(4,-1,1),(4,99,2)"), tag="MERGE 1", fields=result_fields,
               rows=[("4", "40", "2", "DELETE", "3")])
    counters(6, 3)
    wire.query(merge("(5,99,1),(5,51,2)"), tag=None, state="21000")
    counters(6, 4)

    q("""CREATE FUNCTION update_self() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          UPDATE ONLY stock SET units=72 WHERE id=OLD.id;
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER a_update_self BEFORE UPDATE ON stock FOR EACH ROW WHEN (NEW.units=-9) "
      "EXECUTE FUNCTION update_self()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_self_update", "SAVEPOINT", b"T")
    wire.query(merge("(5,-9,1),(5,51,2)"), tag=None, state="27000", ready=b"E")
    q("ROLLBACK TO before_self_update", "ROLLBACK", b"T")
    q("COMMIT", "COMMIT")

    stock = "SELECT id,units FROM stock ORDER BY id"
    expected_stock = [("1", "10"), ("2", "21"), ("3", "30"), ("5", "50")]
    attempted = "SELECT id,amount FROM attempted ORDER BY id,amount"
    expected_attempts = [("1", "-2"), ("1", "-1"), ("2", "-1"), ("2", "21"), ("4", "-1")]
    audit = "SELECT kind,n,total FROM audit ORDER BY seq"
    expected_audit = [("delete", "0", None), ("update", "0", None),
                      ("delete", "0", None), ("update", "1", "21"),
                      ("delete", "1", "40"), ("update", "0", None)]
    wire.query(stock, tag="SELECT 4", rows=expected_stock)
    wire.query(attempted, tag="SELECT 5", rows=expected_attempts)
    wire.query(audit, tag="SELECT 6", rows=expected_audit)

    q("BEGIN", "BEGIN", b"T")
    wire.query(merge("(2,-1,1),(2,25,2)"), tag="MERGE 1", fields=result_fields,
               rows=[("2", "25", "2", "UPDATE", "5")], ready=b"T")
    if server:
        runner.restart_ours_after_crash(server, client)
        wire.sock = server["sock"]
    else:
        q("ROLLBACK", "ROLLBACK")
    wire.query(stock, tag="SELECT 4", rows=expected_stock)
    wire.query(attempted, tag="SELECT 5", rows=expected_attempts)
    wire.query(audit, tag="SELECT 6", rows=expected_audit)


def concurrent_inherited_update(writer, waiter, client, reference):
    q = writer.command
    set_reference_join_order(waiter, reference)
    pid = int(client.data_row_values(waiter.send_statements("SELECT pg_backend_pid()"))[0][0]) if reference else None
    q("CREATE TABLE moving(id int,units int)", "CREATE TABLE")
    q("CREATE TABLE moving_child() INHERITS(moving)", "CREATE TABLE")
    q("INSERT INTO moving_child VALUES(1,10)", "INSERT 0 1")
    q("""CREATE FUNCTION apply_delta() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          IF NEW.units < 0 THEN RETURN NULL; END IF;
          NEW.units := OLD.units + NEW.units;
          RETURN NEW;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER apply_delta BEFORE UPDATE ON moving_child FOR EACH ROW EXECUTE FUNCTION apply_delta()",
      "CREATE TRIGGER")
    waiter.command("SET lock_timeout=8000", "SET")
    q("BEGIN", "BEGIN", b"T")
    q("UPDATE moving_child SET units=12 WHERE id=1", "UPDATE 1", b"T")
    sql = ("MERGE INTO moving t USING (SELECT * FROM (VALUES(1,-1,1),(1,4,2)) src(k,n,ord) ORDER BY ord) s ON t.id=s.k "
           "WHEN MATCHED THEN UPDATE SET units=s.n RETURNING OLD.units AS previous,NEW.units AS current,s.ord")
    waiter.sock.sendall(waiter.packet(b"Q", sql.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer.sock, waiter.sock, "moving_child", pid)
    q("COMMIT", "COMMIT")
    waiter.check(sql, client.read_until_ready(waiter.sock), tag="MERGE 1", rows=[("22", "26", "2")],
                 fields=[("previous", 23), ("current", 23), ("ord", 23)])
    writer.query("SELECT units FROM ONLY moving_child WHERE id=1", rows=[("26",)])


def main():
    args = set(sys.argv[1:])
    assert args <= {"--reference18", "--extended"}
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
        host, port = "127.0.0.1", server["port"]
    try:
        writer = Wire(client, sock, extended="--extended" in args)
        set_reference_join_order(writer, reference)
        mutations(writer, client, server)
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            concurrent_inherited_update(writer, Wire(client, peer), client, reference)
        print(f"Repeated MERGE target checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
