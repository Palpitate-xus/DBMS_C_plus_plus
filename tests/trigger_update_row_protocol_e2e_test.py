#!/usr/bin/env python3
"""BEFORE UPDATE trigger results, generated values, audit rows and recovery."""

import socket
import sys

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import wait_for_merge_row_lock
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, client, server):
    q = wire.command
    q("CREATE TABLE stock(id int PRIMARY KEY, units int NOT NULL, memo text, "
      "ratio int GENERATED ALWAYS AS (120/units) STORED)", "CREATE TABLE")
    q("CREATE TABLE branch(warehouse text) INHERITS(stock)", "CREATE TABLE")
    q("INSERT INTO stock(id,units,memo) VALUES(1,10,'clear'),(2,6,'keep'),(3,10,'return old')", "INSERT 0 3")
    q("INSERT INTO branch(id,units,warehouse) VALUES(4,10,'east'),(5,5,'west')", "INSERT 0 2")
    q("CREATE TABLE row_log(origin text,id int,old_units int,new_units int)", "CREATE TABLE")
    q("CREATE TABLE batch_log(kind text,n int,total int)", "CREATE TABLE")

    q("""CREATE FUNCTION fill_pending() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           NEW.units := OLD.units + 10;
           RETURN NEW;
       END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION finish_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           IF NEW.units = -1 THEN RETURN NULL; END IF;
           IF NEW.units = -9 THEN RAISE EXCEPTION 'reject update'; END IF;
           IF NEW.id = 3 THEN
               OLD.units := OLD.units + 5;
               OLD.memo := NULL;
               RETURN OLD;
           END IF;
           IF OLD.memo = 'clear' AND NEW.units > 0 THEN NEW.memo := NULL; END IF;
           RETURN NEW;
       END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION record_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           INSERT INTO row_log VALUES(TG_RELNAME,NEW.id,OLD.units,NEW.units);
           RETURN NEW;
       END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION record_batch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           INSERT INTO batch_log SELECT 'old',count(*)::int,sum(units)::int FROM prior;
           INSERT INTO batch_log SELECT 'new',count(*)::int,sum(units)::int FROM changed;
           RETURN NULL;
       END $$""", "CREATE FUNCTION")
    for table in ("stock", "branch"):
        q(f"CREATE TRIGGER z_finish BEFORE UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION finish_update()",
          "CREATE TRIGGER")
        q(f"CREATE TRIGGER a_fill BEFORE UPDATE ON {table} FOR EACH ROW WHEN (NEW.units IS NULL OR NEW.units = 0) "
          "EXECUTE FUNCTION fill_pending()", "CREATE TRIGGER")
        q(f"CREATE TRIGGER row_log AFTER UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION record_update()", "CREATE TRIGGER")
    q("CREATE TRIGGER collect_update AFTER UPDATE ON stock REFERENCING OLD TABLE AS prior NEW TABLE AS changed "
      "FOR EACH STATEMENT EXECUTE FUNCTION record_batch()", "CREATE TRIGGER")

    audit = "SELECT origin,id,old_units,new_units FROM row_log ORDER BY id"
    batch = "SELECT kind,n,total FROM batch_log ORDER BY kind,n,total"
    stock = "SELECT id,units,memo,ratio FROM stock ORDER BY id"
    stock_fields = [("id", 23), ("units", 23), ("memo", 25), ("ratio", 23)]
    returned = " RETURNING id, OLD.units AS previous, NEW.units AS current, NEW.memo, NEW.ratio"
    update = "UPDATE stock SET units=CASE WHEN id=2 THEN -1 WHEN id=3 THEN NULL ELSE 0 END WHERE id<=3"
    messages = wire.send_statements(update + returned)
    rows, error, message, names, tag, types = runner.decode_wire_result(messages, include_types=True)
    assert (error, tag, list(zip(names, types))) == (None, "UPDATE 2", [
        ("id", 23), ("previous", 23), ("current", 23), ("memo", 25), ("ratio", 23)]), (message, messages)
    assert sorted(rows) == [["1", "10", "20", None, "6"], ["3", "10", "15", None, "8"]], rows
    row_audit = [("stock", "1", "10", "20"), ("stock", "3", "10", "15")]
    batch_audit = [("new", "2", "35"), ("old", "2", "20")]
    wire.query(audit, tag="SELECT 2", rows=row_audit)
    wire.query(batch, tag="SELECT 2", rows=batch_audit)

    merge = ("MERGE INTO stock t USING (VALUES(2,-1),(4,0),(5,NULL::int)) s(k,n) ON s.k=t.id "
             "WHEN MATCHED THEN UPDATE SET units=s.n RETURNING t.id,t.units,t.ratio,s.n")
    rows, error, message, names, tag, types = runner.decode_wire_result(wire.send_statements(merge), include_types=True)
    assert (error, tag, list(zip(names, types))) == (None, "MERGE 2", [
        ("id", 23), ("units", 23), ("ratio", 23), ("n", 23)]), (message, rows)
    assert sorted(rows) == [["4", "20", "6", "0"], ["5", "15", "8", None]], rows
    row_audit += [("branch", "4", "10", "20"), ("branch", "5", "5", "15")]
    batch_audit = [("new", "2", "35"), ("new", "2", "35"), ("old", "2", "15"), ("old", "2", "20")]
    wire.query(audit, tag="SELECT 4", rows=row_audit)
    wire.query(batch, tag="SELECT 4", rows=batch_audit)
    stock_rows = [("1", "20", None, "6"), ("2", "6", "keep", "20"), ("3", "15", None, "8"),
                  ("4", "20", None, "6"), ("5", "15", None, "8")]
    wire.query(stock, tag="SELECT 5", rows=stock_rows, fields=stock_fields)

    wire.query("UPDATE stock SET units=-1 WHERE id>=1 RETURNING id", tag="UPDATE 0", fields=[("id", 23)])
    batch_audit = [("new", "0", None)] + batch_audit[:2] + [("old", "0", None)] + batch_audit[2:]
    wire.query(batch, tag="SELECT 6", rows=batch_audit)
    wire.query(audit, tag="SELECT 4", rows=row_audit)

    q("CREATE TABLE dedup(id int PRIMARY KEY,units int,memo text)", "CREATE TABLE")
    q("INSERT INTO dedup VALUES(1,10,NULL)", "INSERT 0 1")
    q("CREATE TRIGGER dedup_update BEFORE UPDATE ON dedup FOR EACH ROW EXECUTE FUNCTION finish_update()", "CREATE TRIGGER")
    wire.query("INSERT INTO dedup VALUES(1,-1,NULL) ON CONFLICT(id) DO UPDATE SET units=excluded.units RETURNING units",
               tag="INSERT 0 0", fields=[("units", 23)])
    wire.query("SELECT units FROM dedup WHERE id=1", tag="SELECT 1", rows=[("10",)])

    q("CREATE DOMAIN required_units AS int NOT NULL", "CREATE DOMAIN")
    q("CREATE TABLE domain_stock(id int,units required_units)", "CREATE TABLE")
    q("INSERT INTO domain_stock VALUES(1,17)", "INSERT 0 1")
    q("CREATE TRIGGER a_fill BEFORE UPDATE ON domain_stock FOR EACH ROW WHEN (NEW.units IS NULL) "
      "EXECUTE FUNCTION fill_pending()", "CREATE TRIGGER")
    wire.query("UPDATE domain_stock SET units=NULL", tag=None, state="23502")
    wire.query("SELECT units FROM domain_stock", tag="SELECT 1", rows=[("17",)])

    q("""CREATE FUNCTION update_same_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           UPDATE ONLY stock SET units=3 WHERE id=NEW.id;
           RETURN NEW;
       END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER z_update_same BEFORE UPDATE ON stock FOR EACH ROW WHEN (NEW.units=8) "
      "EXECUTE FUNCTION update_same_row()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_error", "SAVEPOINT", b"T")
    wire.query("UPDATE stock SET units=8 WHERE id=1", tag=None, state="27000", ready=b"E")
    q("ROLLBACK TO before_error", "ROLLBACK", b"T")
    wire.query("UPDATE stock SET units=CASE WHEN id=2 THEN -9 ELSE 4 END WHERE id IN (1,2)",
               tag=None, state="P0001", ready=b"E")
    q("ROLLBACK TO before_error", "ROLLBACK", b"T")
    wire.query(stock, tag="SELECT 5", rows=stock_rows, fields=stock_fields, ready=b"T")
    wire.query(batch, tag="SELECT 6", rows=batch_audit, ready=b"T")
    wire.query(audit, tag="SELECT 4", rows=row_audit, ready=b"T")
    q("COMMIT", "COMMIT")

    q("BEGIN", "BEGIN", b"T")
    q("UPDATE stock SET units=CASE WHEN id=1 THEN 4 ELSE -1 END WHERE id IN (1,2)", "UPDATE 1", b"T")
    if server:
        runner.restart_ours_after_crash(server, client)
        wire.sock = server["sock"]
    else:
        q("ROLLBACK", "ROLLBACK")
    wire.query(stock, tag="SELECT 5", rows=stock_rows, fields=stock_fields)
    wire.query(audit, tag="SELECT 4", rows=row_audit)
    wire.query(batch, tag="SELECT 6", rows=batch_audit)


def concurrent_inherited_update(writer, waiter, client, reference):
    q = writer.command
    pid = int(client.data_row_values(waiter.send_statements("SELECT pg_backend_pid()"))[0][0]) if reference else None
    q("CREATE TABLE moving(id int,units int)", "CREATE TABLE")
    q("CREATE TABLE moving_child() INHERITS(moving)", "CREATE TABLE")
    q("INSERT INTO moving_child VALUES(1,10)", "INSERT 0 1")
    q("CREATE FUNCTION apply_delta() RETURNS trigger LANGUAGE plpgsql AS $$ "
      "BEGIN NEW.units := OLD.units + NEW.units; RETURN NEW; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER apply_delta BEFORE UPDATE ON moving_child FOR EACH ROW EXECUTE FUNCTION apply_delta()",
      "CREATE TRIGGER")
    waiter.command("SET lock_timeout=8000", "SET")
    q("BEGIN", "BEGIN", b"T")
    q("UPDATE moving_child SET units=12 WHERE id=1", "UPDATE 1", b"T")
    sql = ("MERGE INTO moving t USING(VALUES(1,4)) s(k,n) ON t.id=s.k WHEN MATCHED THEN UPDATE SET units=s.n "
           "RETURNING OLD.units AS previous,NEW.units AS current")
    waiter.sock.sendall(waiter.packet(b"Q", sql.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer.sock, waiter.sock, "moving_child", pid)
    q("COMMIT", "COMMIT")
    waiter.check(sql, client.read_until_ready(waiter.sock), tag="MERGE 1",
                 rows=[("22", "26")], fields=[("previous", 23), ("current", 23)])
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
        exercise(writer, client, server)
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            concurrent_inherited_update(writer, Wire(client, peer), client, reference)
        print(f"BEFORE UPDATE trigger and recovery checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
