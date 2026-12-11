#!/usr/bin/env python3
"""Compare row-level BEFORE DELETE results, actual writes, and recovery."""

import select
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import wait_for_merge_row_lock
from session_setting_functions_protocol_e2e_test import Wire


def ordinary_delete(wire):
    q = wire.command
    q("CREATE TABLE dispatch(id int PRIMARY KEY, tracking int NOT NULL, protected bool, note text)", "CREATE TABLE")
    q("CREATE UNIQUE INDEX dispatch_tracking ON dispatch(tracking)", "CREATE INDEX")
    q("INSERT INTO dispatch VALUES (1,10,true,NULL),(2,20,false,'original'),"
      "(3,30,true,'NULL'),(4,40,false,'')", "INSERT 0 4")
    q("CREATE TABLE dispatch_log(seq bigserial, stage text, id int, note text)", "CREATE TABLE")
    q("""CREATE FUNCTION guard_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          INSERT INTO dispatch_log(stage,id,note) VALUES ('guard',OLD.id,OLD.note);
          IF OLD.protected THEN RETURN NULL; END IF;
          OLD.note := 'changed';
          RETURN OLD;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION log_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          INSERT INTO dispatch_log(stage,id,note) VALUES (TG_NAME,OLD.id,OLD.note);
          RETURN OLD;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER b_checked BEFORE DELETE ON dispatch FOR EACH ROW EXECUTE FUNCTION log_dispatch()",
      "CREATE TRIGGER")
    q("CREATE TRIGGER a_guard BEFORE DELETE ON dispatch FOR EACH ROW EXECUTE FUNCTION guard_dispatch()",
      "CREATE TRIGGER")
    q("CREATE TRIGGER c_removed AFTER DELETE ON dispatch FOR EACH ROW EXECUTE FUNCTION log_dispatch()",
      "CREATE TRIGGER")
    q("""CREATE FUNCTION summarize_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          INSERT INTO dispatch_log(stage,id,note) SELECT 'summary',count(*)::int,NULL FROM removed;
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER d_summary AFTER DELETE ON dispatch REFERENCING OLD TABLE AS removed "
      "FOR EACH STATEMENT EXECUTE FUNCTION summarize_dispatch()", "CREATE TRIGGER")
    fields = [("id", 23), ("tracking", 23), ("note", 25)]
    wire.query("DELETE FROM ONLY dispatch WHERE id=1 RETURNING id,tracking,note",
               tag="DELETE 0", fields=fields)
    wire.query("DELETE FROM ONLY dispatch WHERE id=2 RETURNING id,tracking,note",
               tag="DELETE 1", rows=[("2", "20", "original")], fields=fields)
    q("CREATE TABLE remove_request(code int)", "CREATE TABLE")
    q("INSERT INTO remove_request VALUES(3),(4)", "INSERT 0 2")
    wire.query("DELETE FROM dispatch d USING remove_request r WHERE d.id=r.code AND r.code=3 RETURNING d.id",
               tag="DELETE 0", fields=[("id", 23)])
    log = "SELECT stage,id,note FROM dispatch_log ORDER BY seq"
    expected = [("guard", "1", None), ("summary", "0", None),
                ("guard", "2", "original"), ("b_checked", "2", "original"),
                ("c_removed", "2", "original"), ("summary", "1", None),
                ("guard", "3", "NULL"), ("summary", "0", None)]
    wire.query(log, tag="SELECT 8", rows=expected)
    wire.query("INSERT INTO dispatch VALUES(5,10,false,'duplicate')", tag=None, state="23505")
    q("INSERT INTO dispatch VALUES(5,20,false,'reused')", "INSERT 0 1")
    stock = "SELECT id,tracking,note FROM dispatch ORDER BY id"
    rows = [("1", "10", None), ("3", "30", "NULL"), ("4", "40", ""), ("5", "20", "reused")]
    wire.query(stock, tag="SELECT 4", rows=rows)
    return stock, rows, log, expected


def inherited_merge(wire, reference):
    q = wire.command
    if reference:
        q("SET enable_hashjoin=off", "SET")
        q("SET enable_mergejoin=off", "SET")
    q("CREATE TABLE parcels(id int, note text)", "CREATE TABLE")
    q("CREATE TABLE annex() INHERITS(parcels)", "CREATE TABLE")
    q("INSERT INTO annex VALUES(6,'keep'),(7,'try twice'),(8,'remove'),(9,'unchanged')", "INSERT 0 4")
    q("CREATE SEQUENCE delete_gate", "CREATE SEQUENCE")
    q("""CREATE FUNCTION guard_annex() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          IF OLD.id=6 THEN RETURN NULL; END IF;
          IF OLD.id=7 AND nextval('delete_gate')=1 THEN RETURN NEW; END IF;
          RETURN OLD;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER guard_annex BEFORE DELETE ON annex FOR EACH ROW EXECUTE FUNCTION guard_annex()",
      "CREATE TRIGGER")
    wire.query("DELETE FROM parcels WHERE id=6 RETURNING id,note", tag="DELETE 0",
               fields=[("id", 23), ("note", 25)])
    fields = [("id", 23), ("ord", 23), ("merge_action", 25)]

    def merge(values):
        return ("MERGE INTO parcels p USING (SELECT * FROM "
                f"(VALUES {values}) src(k,ord) ORDER BY ord) s ON s.k=p.id "
                "WHEN MATCHED THEN DELETE RETURNING p.id,s.ord,merge_action()")

    wire.query(merge("(6,1),(8,2)"), tag="MERGE 1", fields=fields,
               rows=[("8", "2", "DELETE")])
    wire.query(merge("(6,1),(6,2)"), tag="MERGE 0", fields=fields)
    wire.query(merge("(7,1),(7,2)"), tag="MERGE 1", fields=fields,
               rows=[("7", "2", "DELETE")])
    wire.query(merge("(9,1),(9,2)"), tag=None, state="21000")
    wire.query("SELECT id,note FROM ONLY annex ORDER BY id", tag="SELECT 2",
               rows=[("6", "keep"), ("9", "unchanged")])


def foreign_keys_and_self_change(wire):
    q = wire.command
    q("CREATE TABLE contracts(id int PRIMARY KEY, protected bool)", "CREATE TABLE")
    q("CREATE TABLE items(id int REFERENCES contracts(id) ON DELETE CASCADE)", "CREATE TABLE")
    q("CREATE TABLE held_items(id int, protected bool, contract_id int REFERENCES contracts(id) ON DELETE CASCADE)",
      "CREATE TABLE")
    q("CREATE TABLE witnesses(id int REFERENCES contracts(id) ON DELETE NO ACTION)", "CREATE TABLE")
    q("INSERT INTO contracts VALUES(1,true),(2,false),(3,false)", "INSERT 0 3")
    q("INSERT INTO items VALUES(1),(2),(3)", "INSERT 0 3")
    q("INSERT INTO held_items VALUES(21,true,2),(22,false,2)", "INSERT 0 2")
    q("INSERT INTO witnesses VALUES(1),(3)", "INSERT 0 2")
    q("""CREATE FUNCTION guard_contracts() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          IF OLD.protected THEN RETURN NULL; END IF; RETURN OLD;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER guard_contracts BEFORE DELETE ON contracts FOR EACH ROW EXECUTE FUNCTION guard_contracts()",
      "CREATE TRIGGER")
    q("CREATE TRIGGER guard_items BEFORE DELETE ON held_items FOR EACH ROW EXECUTE FUNCTION guard_contracts()",
      "CREATE TRIGGER")
    wire.query("DELETE FROM contracts WHERE id<3 RETURNING id", tag="DELETE 1", rows=[("2",)])
    wire.query("DELETE FROM contracts WHERE id=3", tag=None, state="23503")
    wire.query("SELECT id FROM contracts ORDER BY id", tag="SELECT 2", rows=[("1",), ("3",)])
    wire.query("SELECT id FROM items ORDER BY id", tag="SELECT 2", rows=[("1",), ("3",)])
    wire.query("SELECT id FROM held_items", rows=[("21",)])
    wire.query("SELECT id FROM witnesses ORDER BY id", tag="SELECT 2", rows=[("1",), ("3",)])
    q("CREATE TABLE revisited(id int PRIMARY KEY, quantity int)", "CREATE TABLE")
    q("INSERT INTO revisited VALUES(1,10),(2,20)", "INSERT 0 2")
    q("""CREATE FUNCTION revise_before_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
          UPDATE revisited SET quantity=quantity+1 WHERE id=OLD.id;
          IF OLD.id=1 THEN RETURN OLD; END IF; RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER revise_before_delete BEFORE DELETE ON revisited FOR EACH ROW "
      "EXECUTE FUNCTION revise_before_delete()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT keep", "SAVEPOINT", b"T")
    wire.query("DELETE FROM revisited WHERE id=1", tag=None, state="27000", ready=b"E")
    q("ROLLBACK TO keep", "ROLLBACK", b"T")
    q("DELETE FROM revisited WHERE id=2", "DELETE 0", b"T")
    q("COMMIT", "COMMIT")
    wire.query("SELECT id,quantity FROM revisited ORDER BY id", tag="SELECT 2",
               rows=[("1", "10"), ("2", "21")])


def concurrent_delete(writer, waiter, client, reference):
    q = writer.command
    q("CREATE TABLE moving(id int PRIMARY KEY, protected bool)", "CREATE TABLE")
    q("INSERT INTO moving VALUES(1,false)", "INSERT 0 1")
    q("CREATE TRIGGER guard_moving BEFORE DELETE ON moving FOR EACH ROW EXECUTE FUNCTION guard_contracts()",
      "CREATE TRIGGER")
    pid = int(client.data_row_values(waiter.send_statements("SELECT pg_backend_pid()"))[0][0]) if reference else None
    waiter.command("SET lock_timeout=8000", "SET")
    q("BEGIN", "BEGIN", b"T")
    q("UPDATE moving SET protected=true WHERE id=1", "UPDATE 1", b"T")
    sql = "DELETE FROM moving WHERE id=1 RETURNING id"
    waiter.sock.sendall(waiter.packet(b"Q", sql.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer.sock, waiter.sock, "moving", pid)
    q("COMMIT", "COMMIT")
    waiter.check(sql, client.read_until_ready(waiter.sock), tag="DELETE 0", fields=[("id", 23)])
    writer.query("SELECT id FROM moving", rows=[("1",)])


def replacement_rule_sql(protect_marked):
    condition = "OLD.protected" if protect_marked else "NOT OLD.protected"
    return ("CREATE OR REPLACE FUNCTION replacement_rule() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            f"IF {condition} THEN RETURN NULL; END IF; RETURN OLD; END $$")


def define_replacement_rule(wire, protect_marked, ready=b"I"):
    wire.command(replacement_rule_sql(protect_marked), "CREATE FUNCTION", ready)


def replacement_delete(wire, deleted):
    wire.query("DELETE FROM replacement_orders RETURNING id", tag="DELETE 1", ready=b"T",
               fields=[("id", 23)], rows=[(str(deleted),)])


def routine_replacement(wire):
    # Same source text can start with different argument and result types.
    for name, sql_type in (("carry_text", "text"), ("carry_integer", "integer")):
        wire.command(f"CREATE FUNCTION {name}(input {sql_type}) RETURNS {sql_type} LANGUAGE plpgsql "
                     "AS $$ BEGIN RETURN input; END $$", "CREATE FUNCTION")
    select = "SELECT carry_text('002') AS txt,carry_integer(2) AS num,carry_text(NULL) AS empty"
    wire.query(select, rows=[("002", "2", None)], fields=[("txt", 25), ("num", 23), ("empty", 25)])
    if wire.extended:
        messages = wire.exchange(wire.parse(select) + wire.bind(result_format=1) + wire.describe_portal() +
                                 wire.execute() + wire.packet(b"S"))
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], messages
        assert wire.client.data_row_values(messages) == [[b"002", struct.pack("!i", 2), None]], messages

    q = wire.command
    q("CREATE TABLE replacement_orders(id int PRIMARY KEY, protected bool)", "CREATE TABLE")
    q("INSERT INTO replacement_orders VALUES(1,true),(2,false)", "INSERT 0 2")
    define_replacement_rule(wire, protect_marked=True)
    q("CREATE TRIGGER replacement_rule BEFORE DELETE ON replacement_orders FOR EACH ROW "
      "EXECUTE FUNCTION replacement_rule()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_replace", "SAVEPOINT", b"T")
    replacement_delete(wire, 2)
    q("ROLLBACK TO before_replace", "ROLLBACK", b"T")
    define_replacement_rule(wire, protect_marked=False, ready=b"T")
    replacement_delete(wire, 1)
    q("ROLLBACK TO before_replace", "ROLLBACK", b"T")
    replacement_delete(wire, 2)
    q("ROLLBACK", "ROLLBACK")
    define_replacement_rule(wire, protect_marked=False)

    q("CREATE TABLE live_rules(id int PRIMARY KEY, replace_now bool)", "CREATE TABLE")
    q("INSERT INTO live_rules VALUES(1,true),(2,false)", "INSERT 0 2")
    q("""CREATE FUNCTION live_rule() RETURNS trigger LANGUAGE plpgsql AS $outer$
       BEGIN
          IF OLD.replace_now THEN
             CREATE OR REPLACE FUNCTION live_rule() RETURNS trigger LANGUAGE plpgsql AS $inner$
               BEGIN RETURN OLD; END
             $inner$;
             RETURN NULL;
          END IF;
          RETURN NULL;
       END
       $outer$""", "CREATE FUNCTION")
    q("CREATE TRIGGER live_rule BEFORE DELETE ON live_rules FOR EACH ROW EXECUTE FUNCTION live_rule()",
      "CREATE TRIGGER")
    # The first row replaces the function and keeps itself. The second
    # invocation must observe the new body within that same command.
    wire.query("DELETE FROM live_rules RETURNING id", tag="DELETE 1", rows=[("2",)], fields=[("id", 23)])
    wire.query("SELECT id FROM live_rules ORDER BY id", rows=[("1",)])


def concurrent_routine_replacement(writer, waiter, client):
    writer.command("BEGIN", "BEGIN", b"T")
    replacement_delete(writer, 1)
    waiter.command("SET lock_timeout=8000", "SET")
    sql = replacement_rule_sql(protect_marked=True)
    waiter.sock.sendall(waiter.packet(b"Q", sql.encode() + b"\0"))
    assert not select.select([waiter.sock], [], [], 0.15)[0], "routine replacement bypassed the shared database lock"
    writer.query("DELETE FROM replacement_orders RETURNING id", tag="DELETE 0", ready=b"T", fields=[("id", 23)])
    writer.command("COMMIT", "COMMIT")
    waiter.check(sql, client.read_until_ready(waiter.sock), tag="CREATE FUNCTION")
    writer.command("BEGIN", "BEGIN", b"T")
    replacement_delete(writer, 2)
    writer.command("ROLLBACK", "ROLLBACK")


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
    try:
        wire = Wire(client, sock, extended="--extended" in args)
        stock, stock_rows, audit, audit_rows = ordinary_delete(wire)
        inherited_merge(wire, reference)
        foreign_keys_and_self_change(wire)
        routine_replacement(wire)
        wire.command("BEGIN", "BEGIN", b"T")
        define_replacement_rule(wire, protect_marked=True, ready=b"T")
        replacement_delete(wire, 2)
        wire.query("DELETE FROM dispatch d USING remove_request r WHERE d.id=r.code RETURNING d.id",
                   tag="DELETE 1", fields=[("id", 23)], rows=[("4",)], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
            host, port = "127.0.0.1", server["port"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query(stock, tag="SELECT 4", rows=stock_rows)
        wire.query(audit, tag="SELECT 8", rows=audit_rows)
        wire.command("BEGIN", "BEGIN", b"T")
        replacement_delete(wire, 1)
        wire.command("ROLLBACK", "ROLLBACK")
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            waiter = Wire(client, peer)
            concurrent_delete(wire, waiter, client, reference)
            if not reference:
                concurrent_routine_replacement(wire, waiter, client)
        print(f"BEFORE DELETE result checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
