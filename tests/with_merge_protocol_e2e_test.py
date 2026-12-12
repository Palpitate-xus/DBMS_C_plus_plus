#!/usr/bin/env python3
"""Exercise WITH/MERGE source identity, statement snapshots and recovery."""

import socket
import sys
from contextlib import closing

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


PHYSICAL_LOOKUP_MERGE = """WITH input(id,k) AS (VALUES
        (1,'9223372036854775806'::bigint), (2,'9223372036854775807'::bigint),
        (3,'-9223372036854775808'::bigint), (4,0::bigint), (5,NULL::bigint))
    MERGE INTO lookup_stock t USING input s ON t.id=s.id
    WHEN MATCHED THEN UPDATE SET qty=(SELECT m.delta FROM lookup_moves m WHERE s.k=m.id)"""


def exercise_physical_lookup(wire, peer):
    q = wire.command
    q("CREATE TABLE lookup_stock(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    q("INSERT INTO lookup_stock VALUES(1,0),(2,0),(3,0),(4,0),(5,0)", "INSERT 0 5")
    q("CREATE TABLE lookup_moves(id bigint PRIMARY KEY, delta int)", "CREATE TABLE")
    q("""INSERT INTO lookup_moves VALUES ('9223372036854775806',11),
        ('9223372036854775807',22),('-9223372036854775808',33)""", "INSERT 0 3")

    def stock(first_quantity, ready=b"I"):
        wire.query("SELECT id,qty FROM lookup_stock ORDER BY id", tag="SELECT 5", ready=ready,
                   rows=[("1", first_quantity), ("2", "22"), ("3", "33"), ("4", None), ("5", None)])

    q(PHYSICAL_LOOKUP_MERGE, "MERGE 5")
    stock("11")
    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    lookup = "SELECT delta FROM lookup_moves WHERE id='9223372036854775806'::bigint"
    wire.query("SELECT qty FROM lookup_stock WHERE id=1", rows=[("11",)], ready=b"T")
    peer.command("UPDATE lookup_moves SET delta=111 WHERE id='9223372036854775806'::bigint", "UPDATE 1")
    q(PHYSICAL_LOOKUP_MERGE, "MERGE 5", b"T")
    stock("11", b"T")
    q("ROLLBACK", "ROLLBACK")

    q("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
    q("UPDATE lookup_moves SET delta=222 WHERE id='9223372036854775806'::bigint", "UPDATE 1", b"T")
    q(PHYSICAL_LOOKUP_MERGE, "MERGE 5", b"T")
    stock("222", b"T")
    q("ROLLBACK", "ROLLBACK")
    stock("11")
    wire.query(lookup, rows=[("111",)])
    wire.query("""SELECT m.id,(SELECT v.delta FROM lookup_moves v WHERE v.id=m.id) AS delta
        FROM lookup_moves m ORDER BY m.id""", tag="SELECT 3",
        rows=[("-9223372036854775808", "33"), ("9223372036854775806", "111"), ("9223372036854775807", "22")])


def exercise_assignments(wire):
    q = wire.command
    q("CREATE TABLE assignment_stock(id int PRIMARY KEY, qty int, note text)", "CREATE TABLE")
    q("INSERT INTO assignment_stock VALUES (1,10,'old'),(2,20,'old'),(3,30,'old')", "INSERT 0 3")
    q("CREATE TABLE assignment_events(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    q("CREATE SEQUENCE assignment_counter START WITH 100", "CREATE SEQUENCE")
    q("""WITH input(k,delta) AS (VALUES(1,1),(2,2),(3,3)),
               labels(k,tag) AS (VALUES (1,'NULL'),(2,NULL::text))
        MERGE INTO assignment_stock t USING input s ON t.id=s.k
        WHEN MATCHED THEN UPDATE SET (qty,note)=(
            SELECT t.qty+s.delta,l.tag FROM labels l WHERE l.k=t.id)""", "MERGE 3")
    wire.query("SELECT id,qty,note FROM assignment_stock ORDER BY id", tag="SELECT 3",
               rows=[("1", "11", "NULL"), ("2", "22", None), ("3", None, None)])

    q("""WITH base(v) AS (VALUES(1)), input(id) AS (VALUES (1),(2))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(SELECT v+nextval('assignment_counter') FROM base)""", "MERGE 2")
    wire.query("SELECT qty FROM assignment_stock WHERE id IN(1,2) ORDER BY qty", tag="SELECT 2",
               rows=[("101",), ("101",)])
    wire.query("SELECT nextval('assignment_counter')", rows=[("101",)])
    q("""WITH base(v) AS (VALUES(1)), input(id) AS (VALUES (1),(2))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(SELECT nextval('assignment_counter') FROM base WHERE v<=t.id)
        WHEN NOT MATCHED BY SOURCE THEN UPDATE SET qty=(SELECT v+t.id FROM base)""", "MERGE 3")
    wire.query("SELECT qty FROM assignment_stock ORDER BY qty", tag="SELECT 3",
               rows=[("4",), ("102",), ("103",)])
    wire.query("SELECT nextval('assignment_counter')", rows=[("104",)])

    q("""WITH lookup(v) AS (VALUES (900)), input(id) AS (VALUES (1))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(WITH lookup(v) AS (VALUES (15)) SELECT v FROM lookup)""", "MERGE 1")
    q("""CREATE FUNCTION save_assignment_stock(key_wanted int,new_quantity int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE saved int;
        BEGIN
          WITH price(v) AS (SELECT new_quantity), input(id) AS (SELECT key_wanted)
          MERGE INTO assignment_stock t USING input s ON t.id=s.id
          WHEN MATCHED THEN UPDATE SET qty=(SELECT (SELECT v FROM price WHERE s.id=t.id))
          RETURNING t.qty INTO saved;
          RETURN saved;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT save_assignment_stock(2,26) AS v", rows=[("26",)], fields=[("v", 23)])
    q("""WITH price(v) AS (INSERT INTO assignment_events VALUES (4,15) RETURNING qty),
        input(id) AS (VALUES (1))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(SELECT v FROM price)""", "MERGE 1")
    wire.query("SELECT id,qty FROM assignment_events", rows=[("4", "15")])

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT assignment_start", "SAVEPOINT", b"T")
    wire.query("""WITH values_written AS (INSERT INTO assignment_events VALUES (1,7),(2,8) RETURNING qty),
                       input(id) AS (VALUES (1))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(SELECT qty FROM values_written)""", ready=b"E", state="21000", tag=None)
    q("ROLLBACK TO SAVEPOINT assignment_start", "ROLLBACK", b"T")
    wire.query("SELECT id,qty FROM assignment_events", rows=[("4", "15")], ready=b"T")
    wire.query("SELECT qty FROM assignment_stock WHERE id=1", rows=[("15",)], ready=b"T")
    q("COMMIT", "COMMIT")

    wire.query("""WITH input AS (SELECT nextval('assignment_counter')::int AS id), price(v) AS (VALUES (1))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET (qty,note)=(SELECT v FROM price)""", state="42601", tag=None)
    wire.query("SELECT nextval('assignment_counter')", rows=[("105",)])


def exercise(wire):
    q = wire.command
    q("CREATE TABLE stock(id int PRIMARY KEY, qty int CHECK (qty>=0))", "CREATE TABLE")
    q("INSERT INTO stock VALUES (1,2),(2,0)", "INSERT 0 2")
    q("CREATE TABLE staged(k int, n int)", "CREATE TABLE")
    q("INSERT INTO staged VALUES (99,999)", "INSERT 0 1")
    q("CREATE TABLE intake(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    q("CREATE TABLE audit_merge(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE SEQUENCE merge_once START WITH 30", "CREATE SEQUENCE")

    wire.query("""WITH staged(k,n,info) AS (VALUES (1,8,'NULL'))
        MERGE INTO stock t USING staged s ON t.id=s.k
        WHEN MATCHED THEN UPDATE SET qty=s.n
        RETURNING t.id, t.qty, s.info, merge_action() AS action""",
        tag="MERGE 1", rows=[("1", "8", "NULL", "UPDATE")],
        fields=[("id", 23), ("qty", 23), ("info", 25), ("action", 25)])
    wire.query("""WITH staged(k,n,info) AS (VALUES (1,8,NULL::text))
        MERGE INTO stock t USING staged s ON t.id=s.k
        WHEN MATCHED THEN UPDATE SET qty=s.n RETURNING s.info""",
        tag="MERGE 1", rows=[(None,)], fields=[("info", 25)])
    wire.query("""WITH staged AS MATERIALIZED (SELECT nextval('merge_once')::int AS id, 9 AS qty)
        MERGE INTO stock t
        USING (SELECT a.id,b.qty FROM staged a JOIN staged b ON a.id=b.id) s ON t.id=s.id
        WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.qty)
        RETURNING t.id, s.qty""", tag="MERGE 1", rows=[("30", "9")])
    wire.query("SELECT nextval('merge_once') AS v", rows=[("31",)], fields=[("v", 20)])

    wire.query("""WITH input AS (INSERT INTO intake VALUES (4,12) RETURNING id,qty),
        log_write AS (INSERT INTO audit_merge VALUES (4))
        MERGE INTO stock t USING input s ON t.id=s.id
        WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.qty)
        RETURNING t.id, t.qty""", tag="MERGE 1", rows=[("4", "12")])
    wire.query("SELECT id FROM audit_merge", rows=[("4",)])
    wire.query("""WITH src AS (VALUES (1,10)), changed AS (
        MERGE INTO stock t USING src s(id,qty) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=s.qty RETURNING t.id,t.qty)
        SELECT c.qty AS changed_qty, (SELECT qty FROM stock WHERE id=1) AS previous_qty FROM changed c""",
        rows=[("10", "8")], fields=[("changed_qty", 23), ("previous_qty", 23)])
    wire.query("""WITH src AS (VALUES (2)), changed AS (
        MERGE INTO stock t USING src s(id) ON t.id=s.id WHEN MATCHED THEN DELETE)
        SELECT 1 AS kept""", rows=[("1",)])

    q("""CREATE FUNCTION save_cte_stock(key_wanted int,new_quantity int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE amount int;
        BEGIN
          WITH source AS (SELECT key_wanted AS id,new_quantity AS qty)
          MERGE INTO stock t USING source s ON t.id=s.id
          WHEN MATCHED THEN UPDATE SET qty=s.qty
          WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.qty) RETURNING t.qty INTO amount;
          IF NOT FOUND THEN RETURN -1; END IF;
          RETURN amount;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT save_cte_stock(1,13) AS v", rows=[("13",)], fields=[("v", 23)])

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_invalid", "SAVEPOINT", b"T")
    wire.query("""WITH input AS (INSERT INTO intake VALUES (5,-1) RETURNING id,qty)
        MERGE INTO stock t USING input s ON t.id=s.id WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.qty)""",
        ready=b"E", state="23514", tag=None)
    q("ROLLBACK TO SAVEPOINT before_invalid", "ROLLBACK", b"T")
    wire.query("SELECT id,qty FROM intake ORDER BY id", ready=b"T", rows=[("4", "12")])
    wire.query("""WITH src(id,qty) AS (VALUES (1,1),(1,2))
        MERGE INTO stock t USING src s ON t.id=s.id WHEN MATCHED THEN UPDATE SET qty=s.qty""",
        ready=b"E", state="21000", tag=None)
    q("ROLLBACK TO SAVEPOINT before_invalid", "ROLLBACK", b"T")
    wire.query("SELECT qty FROM stock WHERE id=1", ready=b"T", rows=[("13",)])
    q("COMMIT", "COMMIT")

    q("BEGIN READ ONLY", "BEGIN", b"T")
    wire.query("""WITH src(id,qty) AS (VALUES (1,14))
        MERGE INTO stock t USING src s ON t.id=s.id WHEN MATCHED THEN UPDATE SET qty=s.qty""",
        ready=b"E", state="25006", tag=None)
    q("ROLLBACK", "ROLLBACK")

    exercise_assignments(wire)
    q("BEGIN", "BEGIN", b"T")
    q("""WITH input AS (INSERT INTO intake VALUES (6,20) RETURNING id,qty)
        MERGE INTO stock t USING input s ON t.id=s.id WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.qty)""",
        "MERGE 1", b"T")
    wire.query("SELECT qty FROM stock WHERE id=6", ready=b"T", rows=[("20",)])
    q("""WITH price(v) AS (INSERT INTO assignment_events VALUES (3,100) RETURNING qty),
        input(id) AS (VALUES (1))
        MERGE INTO assignment_stock t USING input s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=(SELECT v FROM price)""", "MERGE 1", b"T")
    wire.query("SELECT qty FROM assignment_stock WHERE id=1", ready=b"T", rows=[("100",)])


def main():
    args = set(sys.argv[1:])
    assert args <= {"--reference18", "--extended"}, args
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
        peer_address = (host, port) if reference else ("127.0.0.1", server["port"])
        with closing(socket.create_connection(peer_address, timeout=runner.wire_timeout())) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            exercise_physical_lookup(wire, Wire(client, peer, extended=wire.extended))
        exercise(wire)
        wire.command(PHYSICAL_LOOKUP_MERGE, "MERGE 5", b"T")
        wire.query("SELECT qty FROM lookup_stock WHERE id=1", rows=[("111",)], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query("SELECT id,qty FROM stock ORDER BY id", tag="SELECT 3",
                   rows=[("1", "13"), ("4", "12"), ("30", "9")])
        wire.query("SELECT id,qty FROM intake ORDER BY id", rows=[("4", "12")])
        wire.query("SELECT id,qty FROM assignment_events", rows=[("4", "15")])
        wire.query("SELECT id,qty FROM assignment_stock ORDER BY id", tag="SELECT 3",
                   rows=[("1", "15"), ("2", "26"), ("3", "4")])
        wire.query("SELECT qty FROM lookup_stock WHERE id=1", rows=[("11",)])
        wire.query("SELECT delta FROM lookup_moves WHERE id='9223372036854775806'::bigint", rows=[("111",)])
        wire.query("SELECT save_cte_stock(15,7) AS v", rows=[("7",)], fields=[("v", 23)])
        if wire.extended:
            parameterized = """WITH src AS (SELECT $1::int AS id, $2::int AS qty)
                MERGE INTO stock t USING src s ON t.id=s.id
                WHEN MATCHED THEN UPDATE SET qty=s.qty RETURNING t.qty"""
            frames = wire.exchange(wire.parse(parameterized, oids=(23, 23)) +
                                   wire.bind(arguments=(b"15", b"19")) + wire.describe_portal() +
                                   wire.execute() + wire.packet(b"S"))
            wire.check(parameterized, frames, tag="MERGE 1", rows=[("19",)], fields=[("qty", 23)])
        print(f"WITH MERGE passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
