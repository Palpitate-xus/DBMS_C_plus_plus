#!/usr/bin/env python3
"""PL/pgSQL trigger returns control the INSERT image and the affected-row count."""

import socket
import sys

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, wire, server):
    command = wire.command
    wire.query("SELECT oid::int,typlen::int,typbyval,typtype::text,typcategory::text "
               "FROM pg_type WHERE typname='trigger'", tag="SELECT 1",
               rows=[("2279", "4", "t", "p", "P")])
    wire.query("CREATE FUNCTION invalid_return_arg(x int) RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN RETURN NULL; END $$", tag=None, state="42P13")
    wire.query("CREATE FUNCTION invalid_return_lang() RETURNS trigger LANGUAGE sql "
               "AS $$ SELECT NULL $$", tag=None, state="42P13")
    wire.query("CREATE TABLE pseudotype_storage(x pg_catalog.trigger)", tag=None, state="42P16")
    wire.query("CREATE DOMAIN pseudotype_domain AS trigger", tag=None, state="42804")
    wire.query("SELECT 'plain'::trigger", tag=None, state="0A000")
    wire.query("SELECT NULL::trigger", tag=None, state="0A000")
    wire.query("SELECT 1::trigger", tag=None, state="42846")

    command("CREATE TABLE stock(id int PRIMARY KEY DEFAULT 2, units int NOT NULL, memo text, "
            "subtotal int GENERATED ALWAYS AS (units*2) STORED, CHECK (units >= 0))", "CREATE TABLE")
    command("CREATE TABLE branch() INHERITS (stock)", "CREATE TABLE")
    command("INSERT INTO branch(id,units) VALUES(10,10)", "INSERT 0 1")
    command("CREATE TABLE trace(event text,n int)", "CREATE TABLE")

    command("""CREATE FUNCTION choose_stock() RETURNS pg_catalog.trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.id = 2 THEN RETURN NULL; END IF;
            IF NEW.id = 8 THEN RETURN OLD; END IF;
            IF NEW.id = 9 THEN RAISE EXCEPTION 'reject candidate'; END IF;
            NEW.units := NEW.units + 5;
            IF NEW.memo = 'clear' THEN NEW.memo := NULL; END IF;
            RETURN NEW;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT choose_stock()", tag=None, state="0A000")
    command("CREATE FUNCTION fill_stock() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN NEW.units = 3; RETURN NEW; END $$", "CREATE FUNCTION")
    command("CREATE TRIGGER z_choose BEFORE INSERT ON stock FOR EACH ROW EXECUTE FUNCTION choose_stock()",
            "CREATE TRIGGER")
    command("CREATE TRIGGER a_fill BEFORE INSERT ON stock FOR EACH ROW WHEN (NEW.units IS NULL) "
            "EXECUTE FUNCTION fill_stock()", "CREATE TRIGGER")
    command("CREATE FUNCTION row_trace() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN INSERT INTO trace VALUES(TG_WHEN,NEW.units); RETURN NEW; END $$", "CREATE FUNCTION")
    command("CREATE FUNCTION stmt_trace() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN INSERT INTO trace SELECT 'total',count(*)::int FROM accepted; RETURN NULL; END $$", "CREATE FUNCTION")
    command("CREATE TRIGGER row_trace AFTER INSERT ON stock FOR EACH ROW EXECUTE FUNCTION row_trace()", "CREATE TRIGGER")
    command("CREATE TRIGGER stmt_trace AFTER INSERT ON stock REFERENCING NEW TABLE AS accepted "
            "FOR EACH STATEMENT EXECUTE FUNCTION stmt_trace()", "CREATE TRIGGER")

    stock = "SELECT id,units,memo,subtotal FROM stock ORDER BY id"
    fields = [("id", 23), ("units", 23), ("memo", 25), ("subtotal", 23)]
    rows = [("1", "16", None, "32"), ("3", "8", "null", "16"), ("10", "48", None, "96")]
    merge = ("MERGE INTO stock t USING (VALUES (1,11,'clear'),(2,NULL,'skip'),(3,NULL,'null'),(8,0,'skip'),(10,48,NULL)) "
             "s(k,n,m) ON t.id=s.k WHEN MATCHED THEN UPDATE SET units=s.n "
             "WHEN NOT MATCHED THEN INSERT(id,units,memo) VALUES(s.k,s.n,s.m)")
    # MERGE may produce the inherited update before or after the new rows.
    result = wire.send_statements(merge + " RETURNING t.id,t.units,t.memo,t.subtotal,s.k")
    actual, state, message, names, tag, types = runner.decode_wire_result(result, include_types=True)
    assert (state, tag, list(zip(names, types))) == (None, "MERGE 3", fields + [("k", 23)]), (state, message, result)
    assert sorted(actual, key=lambda row: int(row[0])) == [list(row) + [row[0]] for row in rows], actual
    wire.query(stock, tag="SELECT 3", fields=fields, rows=rows)
    audit = "SELECT event,n FROM trace ORDER BY event,n"
    audit_rows = [("AFTER", "8"), ("AFTER", "16"), ("total", "2")]
    wire.query(audit, tag="SELECT 3", rows=audit_rows)

    wire.query("INSERT INTO stock DEFAULT VALUES RETURNING id", tag="INSERT 0 0", fields=[("id", 23)])
    wire.query("INSERT INTO stock(id,units) VALUES(8,1) ON CONFLICT DO NOTHING RETURNING id",
               tag="INSERT 0 0", fields=[("id", 23)])
    wire.query("MERGE INTO stock t USING (VALUES(2,20)) s(k,n) ON t.id=s.k "
               "WHEN NOT MATCHED THEN INSERT(id,units) VALUES(s.k,s.n) RETURNING t.id",
               tag="MERGE 0", fields=[("id", 23)])
    audit_rows = audit_rows[:2] + [("total", "0")] * 3 + audit_rows[2:]
    wire.query(audit, tag="SELECT 6", rows=audit_rows)

    command("BEGIN", "BEGIN", b"T")
    command("SAVEPOINT pre_error", "SAVEPOINT", b"T")
    wire.query("INSERT INTO stock(id,units) VALUES(4,12),(9,1)", tag=None, state="P0001", ready=b"E")
    command("ROLLBACK TO pre_error", "ROLLBACK", b"T")
    wire.query(stock, tag="SELECT 3", fields=fields, rows=rows, ready=b"T")
    command("COMMIT", "COMMIT")
    command("CREATE FUNCTION missing_result() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NULL; END $$", "CREATE FUNCTION")
    command("CREATE TRIGGER missing_result AFTER INSERT ON stock FOR EACH STATEMENT EXECUTE FUNCTION missing_result()",
            "CREATE TRIGGER")
    wire.query("INSERT INTO stock(id,units) VALUES(4,12)", tag=None, state="2F005")
    command("DROP TRIGGER missing_result ON stock", "DROP TRIGGER")

    command("BEGIN", "BEGIN", b"T")
    wire.query("INSERT INTO stock(id,units) VALUES(4,5),(2,NULL) RETURNING id,units", tag="INSERT 0 1",
               fields=fields[:2], rows=[("4", "10")], ready=b"T")
    if server:
        runner.restart_ours_after_crash(server, client)
        wire.sock = server["sock"]
    else:
        command("ROLLBACK", "ROLLBACK")
    wire.query(stock, tag="SELECT 3", fields=fields, rows=rows)
    wire.query(audit, tag="SELECT 6", rows=audit_rows)
    command("INSERT INTO stock(id,units) VALUES(4,5)", "INSERT 0 1")

    command("CREATE TABLE copy_stock(id int,units int)", "CREATE TABLE")
    command("CREATE FUNCTION fill_copy_stock() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN IF NEW.id=2 THEN RETURN NULL; END IF; NEW.units := NEW.units+4; RETURN NEW; END $$", "CREATE FUNCTION")
    command("CREATE TRIGGER copy_filter BEFORE INSERT ON copy_stock FOR EACH ROW EXECUTE FUNCTION fill_copy_stock()",
            "CREATE TRIGGER")
    copy = "COPY copy_stock FROM STDIN"
    begin_copy(client, wire.sock, copy, columns=2)
    wire.sock.sendall(wire.packet(b"d", b"1\t3\n2\t4\n3\t5\n") + wire.packet(b"c"))
    wire.check(copy, finish_simple_copy(client, wire.sock), tag="COPY 2")
    wire.query("SELECT id,units FROM copy_stock ORDER BY id", tag="SELECT 2", fields=fields[:2],
               rows=[("1", "7"), ("3", "9")])


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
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
        exercise(client, Wire(client, sock), server)
        print(f"Trigger INSERT row and return checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
