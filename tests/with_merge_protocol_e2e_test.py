#!/usr/bin/env python3
"""Exercise WITH/MERGE source identity, statement snapshots and recovery."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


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

    q("BEGIN", "BEGIN", b"T")
    q("""WITH input AS (INSERT INTO intake VALUES (6,20) RETURNING id,qty)
        MERGE INTO stock t USING input s ON t.id=s.id WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.qty)""",
        "MERGE 1", b"T")
    wire.query("SELECT qty FROM stock WHERE id=6", ready=b"T", rows=[("20",)])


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
        exercise(wire)
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query("SELECT id,qty FROM stock ORDER BY id", tag="SELECT 3",
                   rows=[("1", "13"), ("4", "12"), ("30", "9")])
        wire.query("SELECT id,qty FROM intake ORDER BY id", rows=[("4", "12")])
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
