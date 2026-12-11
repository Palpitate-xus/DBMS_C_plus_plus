#!/usr/bin/env python3
"""MERGE statement events, ordered row events and action-specific transition tables."""

import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import checked_queries
from session_setting_functions_protocol_e2e_test import Wire


def concurrent_contexts(client, wire, peer, reference):
    routine_type = "trigger" if reference else "integer"
    wire.command("CREATE TABLE concurrent_audit(label text, amount int)", "CREATE TABLE")
    wire.command(f"""CREATE FUNCTION collect_concurrent() RETURNS {routine_type} LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO concurrent_audit SELECT TG_RELNAME,units FROM revised;
            RETURN NULL;
        END $$""", "CREATE FUNCTION")
    for table in ("east_counter", "west_counter"):
        wire.command(f"CREATE TABLE {table}(id int PRIMARY KEY,units int)", "CREATE TABLE")
        wire.command(f"INSERT INTO {table} VALUES(1,0)", "INSERT 0 1")
        wire.command(f"CREATE TRIGGER stamp_change AFTER UPDATE ON {table} REFERENCING NEW TABLE AS revised "
                     "FOR EACH STATEMENT EXECUTE FUNCTION collect_concurrent()", "CREATE TRIGGER")

    def apply(connection, table, base, gate):
        for iteration in range(4):
            gate.wait(timeout=15)
            sql = (f"MERGE INTO {table} t USING (VALUES(1,{base + iteration})) s(k,n) ON t.id=s.k "
                   "WHEN MATCHED THEN UPDATE SET units=s.n")
            connection.command(sql, "MERGE 1")

    with ThreadPoolExecutor(2) as pool:
        gate = Barrier(2)
        east = pool.submit(apply, wire, "east_counter", 100, gate)
        west = pool.submit(apply, peer, "west_counter", 200, gate)
        east.result(timeout=60)
        west.result(timeout=60)
    wire.query("SELECT label,amount FROM concurrent_audit ORDER BY label,amount", tag="SELECT 8",
               rows=[(table, str(base + i)) for table, base in (("east_counter", 100), ("west_counter", 200))
                     for i in range(4)], fields=[("label", 25), ("amount", 23)])


def exercise(client, wire, reference, server):
    routine_type = "trigger" if reference else "integer"
    q = wire.command
    for sql, tag in (
        ("CREATE TABLE inventory(id int,units int)", "CREATE TABLE"),
        ("CREATE TABLE regional(remark text,units int,id int)", "CREATE TABLE"),
        ("ALTER TABLE regional INHERIT inventory", "ALTER TABLE"),
        ("INSERT INTO inventory VALUES(1,10),(4,40)", "INSERT 0 2"),
        ("INSERT INTO regional VALUES('east',20,2),('west',30,3)", "INSERT 0 2"),
        ("CREATE TABLE incoming(seq int,k int,n int)", "CREATE TABLE"),
        ("INSERT INTO incoming VALUES(1,1,11),(2,2,NULL),(3,5,50),(4,4,0),(5,3,33)", "INSERT 0 5"),
        ("CREATE TABLE audit(seq bigserial,event text,row_id int,amount int)", "CREATE TABLE"),
    ):
        q(sql, tag)

    q(f"""CREATE FUNCTION record_event() RETURNS {routine_type} LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_LEVEL='STATEMENT' THEN
                INSERT INTO audit(event) VALUES(TG_NAME);
            ELSIF TG_OP='DELETE' THEN
                INSERT INTO audit(event,row_id,amount) VALUES(TG_NAME,OLD.id,OLD.units);
            ELSE
                INSERT INTO audit(event,row_id,amount) VALUES(TG_NAME,NEW.id,NEW.units);
            END IF;
            RETURN NULL;
        END $$""", "CREATE FUNCTION")
    for operation in ("delete", "update", "insert"):
        for timing in ("after", "before"):
            q(f"CREATE TRIGGER {timing}_{operation} {timing} {operation} ON inventory FOR EACH STATEMENT "
              "EXECUTE FUNCTION record_event()", "CREATE TRIGGER")
        q(f"CREATE TRIGGER parent_row_{operation} AFTER {operation} ON inventory FOR EACH ROW "
          "EXECUTE FUNCTION record_event()", "CREATE TRIGGER")
    for operation in ("update", "delete"):
        q(f"CREATE TRIGGER wrong_child_stmt_{operation} AFTER {operation} ON regional FOR EACH STATEMENT "
          "EXECUTE FUNCTION record_event()", "CREATE TRIGGER")
        for name in ("z", "a"):
            q(f"CREATE TRIGGER {name}_child_row_{operation} AFTER {operation} ON regional FOR EACH ROW "
              "EXECUTE FUNCTION record_event()", "CREATE TRIGGER")

    for operation, alias, image in (("insert", "written", "new"), ("delete", "removed", "old"),
                                    ("update", "revised", "new")):
        q(f"""CREATE FUNCTION audit_{alias}() RETURNS {routine_type} LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO audit(event,row_id,amount) SELECT TG_NAME,count(*)::int,sum(units)::int FROM {alias};
                RETURN NULL;
            END $$""", "CREATE FUNCTION")
        q(f"CREATE TRIGGER z_transition_{operation} AFTER {operation} ON inventory REFERENCING {image} TABLE AS {alias} "
          f"FOR EACH STATEMENT EXECUTE FUNCTION audit_{alias}()", "CREATE TRIGGER")

    q(f"""CREATE FUNCTION audit_old_updates() RETURNS {routine_type} LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO audit(event,row_id,amount) SELECT TG_NAME,count(*)::int,sum(units)::int FROM prior;
            RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER y_old_updates AFTER UPDATE ON inventory REFERENCING OLD TABLE AS prior "
      "FOR EACH STATEMENT EXECUTE FUNCTION audit_old_updates()", "CREATE TRIGGER")

    merge = ("MERGE INTO inventory t USING (SELECT k,n FROM incoming ORDER BY seq) s ON t.id=s.k "
             "WHEN MATCHED AND s.n IS NULL THEN DELETE "
             "WHEN MATCHED AND s.n=0 THEN DO NOTHING WHEN MATCHED THEN UPDATE SET units=s.n "
             "WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.n)")
    before = [(f"before_{event}", None, None) for event in ("insert", "update", "delete")]
    after = [("after_delete", None, None), ("z_transition_delete", "1", "20"),
             ("after_update", None, None), ("y_old_updates", "2", "40"),
             ("z_transition_update", "2", "44"), ("after_insert", None, None), ("z_transition_insert", "1", "50")]
    row_events = [("parent_row_update", "1", "11"), ("a_child_row_delete", "2", "20"),
                  ("z_child_row_delete", "2", "20"), ("parent_row_insert", "5", "50"),
                  ("a_child_row_update", "3", "33"), ("z_child_row_update", "3", "33")]
    audit = "SELECT event,row_id,amount FROM audit ORDER BY seq"
    audit_fields = [("event", 25), ("row_id", 23), ("amount", 23)]
    checked_queries(runner, client, wire.sock)(merge + " RETURNING t.id,t.units", tag="MERGE 4",
        rows=[("1", "11"), ("2", "20"), ("3", "33"), ("5", "50")], names=("id", "units"), types=(23, 23))
    # PostgreSQL's fixture plan produces the final matched row before the
    # unmatched insert. Both plans must keep each row's triggers in name order.
    if reference:
        row_events = row_events[:3] + row_events[4:] + row_events[3:4]
    wire.query(audit, tag="SELECT 16", rows=before + row_events + after, fields=audit_fields)
    stock = "SELECT id,units FROM inventory ORDER BY id"
    stored = [("1", "11"), ("3", "33"), ("4", "40"), ("5", "50")]
    wire.query(stock, tag="SELECT 4", rows=stored, fields=[("id", 23), ("units", 23)])

    q("TRUNCATE audit", "TRUNCATE TABLE")
    q(merge.replace("FROM incoming ORDER BY seq", "FROM incoming WHERE false ORDER BY seq"), "MERGE 0")
    empty = [(event, "0", None) if event.startswith(("z_transition", "y_old")) else (event, None, None)
             for event, _, _ in after]
    wire.query(audit, tag="SELECT 10", rows=before + empty, fields=audit_fields)

    q(f"CREATE FUNCTION reject_merge() RETURNS {routine_type} LANGUAGE plpgsql "
      "AS $$ BEGIN RAISE EXCEPTION 'reject stock merge'; RETURN NULL; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER zz_reject AFTER UPDATE ON inventory FOR EACH STATEMENT EXECUTE FUNCTION reject_merge()",
      "CREATE TRIGGER")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_reject", "SAVEPOINT", b"T")
    wire.query(merge, tag=None, state="P0001", ready=b"E")
    q("ROLLBACK TO before_reject", "ROLLBACK", b"T")
    wire.query(audit, tag="SELECT 10", rows=before + empty, fields=audit_fields, ready=b"T")
    wire.query(stock, tag="SELECT 4", rows=stored, fields=[("id", 23), ("units", 23)], ready=b"T")
    q("COMMIT", "COMMIT")
    q("DROP TRIGGER zz_reject ON inventory", "DROP TRIGGER")

    q("BEGIN", "BEGIN", b"T")
    q("MERGE INTO inventory t USING (VALUES(6,NULL::int)) s(k,n) ON t.id=s.k "
      "WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.n)", "MERGE 1", b"T")
    wire.query("SELECT row_id,amount FROM audit WHERE event='parent_row_insert' ORDER BY seq DESC LIMIT 1",
               rows=[("6", None)], fields=[("row_id", 23), ("amount", 23)], tag="SELECT 1", ready=b"T")
    if server:
        runner.restart_ours_after_crash(server, client)
        wire.sock = server["sock"]
    else:
        q("ROLLBACK", "ROLLBACK")
    wire.query(stock, tag="SELECT 4", rows=stored, fields=[("id", 23), ("units", 23)])
    wire.query(audit, tag="SELECT 10", rows=before + empty, fields=audit_fields)

    if not reference:
        q("CREATE TRIGGER before_child_delete BEFORE DELETE ON regional FOR EACH ROW "
          "EXECUTE FUNCTION record_event()", "CREATE TRIGGER")
        wire.query(merge, tag=None, state="0A000")
        wire.query(stock, tag="SELECT 4", rows=stored, fields=[("id", 23), ("units", 23)])
        wire.query(audit, tag="SELECT 10", rows=before + empty, fields=audit_fields)
        q("DROP TRIGGER before_child_delete ON regional", "DROP TRIGGER")

    q("CREATE TABLE before_input(k int,n int)", "CREATE TABLE")
    q("CREATE TABLE before_destination(k int,n int)", "CREATE TABLE")
    q(f"CREATE FUNCTION seed_input() RETURNS {routine_type} LANGUAGE plpgsql AS $$ BEGIN "
      "INSERT INTO before_input VALUES(7,3); RETURN NULL; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER seed BEFORE INSERT ON before_destination FOR EACH STATEMENT EXECUTE FUNCTION seed_input()",
      "CREATE TRIGGER")
    q("MERGE INTO before_destination t USING before_input s ON t.k=s.k "
      "WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.n)", "MERGE 0")
    wire.query("SELECT k,n FROM before_input", rows=[("7", "3")], fields=[("k", 23), ("n", 23)], tag="SELECT 1")
    wire.query("SELECT k,n FROM before_destination", fields=[("k", 23), ("n", 23)], tag="SELECT 0")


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
        host, port = "127.0.0.1", server["port"]
        sock = server["sock"]
    try:
        wire = Wire(client, sock)
        exercise(client, wire, reference, server)
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            concurrent_contexts(client, wire, Wire(client, peer), reference)
        print(f"MERGE trigger event, recovery and connection checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
