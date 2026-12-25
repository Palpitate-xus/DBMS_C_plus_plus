#!/usr/bin/env python3
"""PL/pgSQL FOUND and RETURNING INTO follow actual writes."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def create_fixture(wire):
    q = wire.command
    q("CREATE TABLE found_rows(id int PRIMARY KEY, qty int NOT NULL)", "CREATE TABLE")
    q("INSERT INTO found_rows VALUES (1,10)", "INSERT 0 1")
    q("CREATE TABLE found_skipped(id int DEFAULT 3 PRIMARY KEY, qty int DEFAULT 1)", "CREATE TABLE")
    q("INSERT INTO found_skipped VALUES (1,10)", "INSERT 0 1")
    q("CREATE TABLE found_audit(event text)", "CREATE TABLE")
    q("CREATE SEQUENCE found_returning_seq", "CREATE SEQUENCE")
    q("CREATE TABLE merge_variables(id int PRIMARY KEY, description text, qty int)", "CREATE TABLE")
    q("""CREATE FUNCTION suppress_found_row() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO found_audit VALUES (TG_OP); RETURN NULL; END $$""", "CREATE FUNCTION")
    for event in ("INSERT", "UPDATE", "DELETE"):
        q(f"CREATE TRIGGER found_skip_{event.lower()} BEFORE {event} ON found_skipped "
          "FOR EACH ROW EXECUTE FUNCTION suppress_found_row()", "CREATE TRIGGER")
    q("""CREATE FUNCTION mutation_found_core() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE score int := 0;
        BEGIN
          INSERT INTO found_rows VALUES (2,20);
          IF FOUND THEN score := score + 1; END IF;
          INSERT INTO found_rows VALUES (2,0) ON CONFLICT DO NOTHING;
          IF NOT FOUND THEN score := score + 2; END IF;
          PERFORM 1;
          INSERT INTO found_rows VALUES (2,0)
            ON CONFLICT(id) DO UPDATE SET qty=99 WHERE false;
          IF NOT FOUND THEN score := score + 4; END IF;
          INSERT INTO found_rows VALUES (2,22) ON CONFLICT(id) DO UPDATE SET qty=excluded.qty;
          IF FOUND THEN score := score + 128; END IF;
          UPDATE found_rows SET qty=qty+1 WHERE id=2;
          IF FOUND THEN score := score + 8; END IF;
          UPDATE found_rows SET qty=99 WHERE id=0;
          IF NOT FOUND THEN score := score + 16; END IF;
          DELETE FROM found_rows WHERE id=2;
          IF FOUND THEN score := score + 32; END IF;
          DELETE FROM found_rows WHERE id=2;
          IF NOT FOUND THEN score := score + 64; END IF;
          RETURN score;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION mutation_found_skip() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE score int := 0;
        BEGIN
          PERFORM 1; INSERT INTO found_skipped DEFAULT VALUES;
          IF NOT FOUND THEN score := score + 1; END IF;
          PERFORM 1; UPDATE found_skipped SET qty=20 WHERE id=1;
          IF NOT FOUND THEN score := score + 2; END IF;
          PERFORM 1; DELETE FROM found_skipped WHERE id=1;
          IF NOT FOUND THEN score := score + 4; END IF;
          RETURN score;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION mutation_found_merge() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE score int := 0; new_amount int;
        BEGIN
          MERGE INTO found_rows t USING (VALUES (1)) s(id) ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET qty=t.qty+1;
          IF FOUND THEN score := score + 1; END IF;
          MERGE INTO found_rows t USING (VALUES (8)) s(id) ON t.id=s.id
            WHEN MATCHED THEN DELETE;
          IF NOT FOUND THEN score := score + 2; END IF;
          MERGE INTO found_rows t USING (VALUES (8)) s(id) ON t.id=s.id
            WHEN NOT MATCHED THEN INSERT VALUES (s.id,40) RETURNING t.qty INTO new_amount;
          IF FOUND THEN score := score + new_amount; END IF;
          RETURN score;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION mutation_found_cte() RETURNS bool LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM 1;
          WITH auxiliary AS (INSERT INTO found_rows VALUES(7,70) RETURNING id)
            UPDATE found_rows SET qty=0 WHERE id=0;
          RETURN FOUND;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION mutation_found_returning(mode int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE v int := 89;
        BEGIN
          IF mode = 1 THEN
            UPDATE found_rows SET qty=qty+2 WHERE id=1 RETURNING qty INTO v;
            IF NOT FOUND THEN RETURN -1; END IF;
          ELSIF mode = 2 THEN
            PERFORM 1;
            DELETE FROM found_rows WHERE id=0 RETURNING qty INTO v;
            IF FOUND OR v IS NOT NULL THEN RETURN -2; END IF;
          ELSIF mode = 3 THEN
            DELETE FROM found_rows WHERE id=0 RETURNING qty INTO STRICT v;
          ELSIF mode = 4 THEN
            INSERT INTO found_rows VALUES (90,nextval('found_returning_seq')),
              (91,nextval('found_returning_seq')) RETURNING qty INTO v;
          ELSE
            INSERT INTO found_rows VALUES (11,110) RETURNING qty INTO v;
            IF NOT FOUND OR v <> 110 THEN RETURN -3; END IF;
            DELETE FROM found_rows WHERE id=11 RETURNING NULL::int INTO v;
            IF NOT FOUND OR v IS NOT NULL THEN RETURN -4; END IF;
            RETURN 110;
          END IF;
          RETURN v;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION merge_variable_values(key_wanted int, payload text, amount int) RETURNS text
        LANGUAGE plpgsql AS $$
        DECLARE action_taken text; returned_amount int;
        BEGIN
          MERGE INTO merge_variables t USING (VALUES($1)) s(id)
            ON t.id=s.id AND t.id=merge_variable_values.key_wanted
            WHEN MATCHED AND amount>=0 THEN UPDATE
              SET (description, qty) = (SELECT payload, t.qty+amount)
            WHEN NOT MATCHED AND amount>=0 THEN INSERT VALUES(s.id, payload, amount)
            RETURNING merge_action(), amount INTO action_taken, returned_amount;
          IF NOT FOUND THEN RETURN 'none'; END IF;
          RETURN action_taken || ':' || returned_amount::text;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION merge_variable_select("Id" int, replacement int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE changed int;
        BEGIN
          MERGE INTO merge_variables t USING (SELECT "Id") s ON t.id=s."Id"
            WHEN MATCHED THEN UPDATE SET qty=replacement
            WHEN NOT MATCHED BY SOURCE AND t.id=replacement THEN UPDATE SET qty=77
            RETURNING replacement INTO changed;
          RETURN changed;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION merge_variable_ambiguous(qty int) RETURNS bool LANGUAGE plpgsql AS $$
        BEGIN
          MERGE INTO merge_variables t USING (SELECT (nextval('found_returning_seq'))::int AS id) s
            ON t.id=s.id WHEN MATCHED AND qty>0 THEN DELETE;
          RETURN FOUND;
        END $$""", "CREATE FUNCTION")


def verify(wire):
    q = wire.command
    for function, expected, oid in (("mutation_found_core()", "255", 23),
                                   ("mutation_found_skip()", "7", 23),
                                   ("mutation_found_merge()", "43", 23),
                                   ("mutation_found_cte()", "f", 16),
                                   ("mutation_found_returning(1)", "13", 23),
                                   ("mutation_found_returning(2)", None, 23),
                                   ("mutation_found_returning(5)", "110", 23)):
        wire.query(f"SELECT {function} AS v", rows=[(expected,)], fields=[("v", oid)])
    wire.query("SELECT id,qty FROM found_skipped", rows=[("1", "10")])
    wire.query("SELECT event FROM found_audit ORDER BY event", tag="SELECT 3",
               rows=[("DELETE",), ("INSERT",), ("UPDATE",)])
    wire.query("SELECT mutation_found_returning(3) AS v", tag=None, state="P0002")
    wire.query("SELECT mutation_found_returning(4) AS v", tag=None, state="P0003")
    wire.query("SELECT nextval('found_returning_seq') AS v", rows=[("3",)], fields=[("v", 20)])
    query = "SELECT id,qty FROM found_rows ORDER BY id"
    rows = [("1", "13"), ("7", "70"), ("8", "40")]
    wire.query(query, tag="SELECT 3", rows=rows)

    # The positional argument is a source value. This deliberately includes
    # quotes and a name appearing in the SQL body, then passes a real NULL.
    wire.query("SELECT merge_variable_values(8,'it''s payload',7) AS v", rows=[("INSERT:7",)], fields=[("v", 25)])
    wire.query("SELECT description FROM merge_variables WHERE id=8", rows=[("it's payload",)])
    wire.query("SELECT merge_variable_values(8,NULL,3) AS v", rows=[("UPDATE:3",)], fields=[("v", 25)])
    wire.query("SELECT merge_variable_values(9,'skip',-1) AS v", rows=[("none",)], fields=[("v", 25)])
    wire.query("SELECT merge_variable_values(10,'NULL',1) AS v", rows=[("INSERT:1",)], fields=[("v", 25)])
    wire.query("SELECT merge_variable_select(10,6) AS v", rows=[("6",)], fields=[("v", 23)])
    wire.query("SELECT merge_variable_select(999,8) AS v", rows=[("8",)], fields=[("v", 23)])
    wire.query("SELECT merge_variable_ambiguous(1) AS v", tag=None, state="42702")
    wire.query("SELECT nextval('found_returning_seq') AS v", rows=[("4",)], fields=[("v", 20)])
    merged = "SELECT id,description,qty FROM merge_variables ORDER BY id"
    merged_rows = [("8", None, "77"), ("10", "NULL", "6")]
    wire.query(merged, tag="SELECT 2", rows=merged_rows)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_multirow", "SAVEPOINT", b"T")
    wire.query("SELECT mutation_found_returning(4) AS v", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_multirow", "ROLLBACK", b"T")
    wire.query("SELECT mutation_found_returning(1) AS v", rows=[("15",)], ready=b"T", fields=[("v", 23)])
    wire.query("SELECT merge_variable_values(11,'uncommitted',2) AS v", rows=[("INSERT:2",)], ready=b"T")
    return query, rows, merged, merged_rows


def verify_insert_returning_demand(wire):
    q = wire.command
    q("CREATE TABLE returning_demand(id int PRIMARY KEY, qty bigint)", "CREATE TABLE")
    q("INSERT INTO returning_demand VALUES (1,10)", "INSERT 0 1")
    q("CREATE SEQUENCE returning_input", "CREATE SEQUENCE")
    q("CREATE SEQUENCE returning_output", "CREATE SEQUENCE")
    commands = (
        ("values", "VALUES (2,nextval('returning_input')),(3,nextval('returning_input')),"
         "(4,nextval('returning_input'))", 2, 2),
        ("select", "SELECT i,nextval('returning_input') FROM generate_series(2,5) AS g(i)", 4, 4),
        ("conflict", "VALUES (1,nextval('returning_input')),(2,nextval('returning_input')),"
         "(3,nextval('returning_input')),(4,nextval('returning_input')) ON CONFLICT DO NOTHING", 7, 6),
        ("upsert", "VALUES (1,nextval('returning_input')),(2,nextval('returning_input')),"
         "(3,nextval('returning_input')) ON CONFLICT(id) DO UPDATE SET qty=excluded.qty", 9, 8),
    )
    for kind, source, input_calls, output_calls in commands:
        q(f"""CREATE FUNCTION demand_{kind}() RETURNS bigint LANGUAGE plpgsql AS $$
            DECLARE n bigint;
            BEGIN
              INSERT INTO returning_demand {source} RETURNING nextval('returning_output') INTO n;
              RETURN n;
            END $$""", "CREATE FUNCTION")
        wire.query(f"SELECT demand_{kind}()", tag=None, state="P0003")
        wire.query("SELECT currval('returning_input'),currval('returning_output')",
                   rows=[(str(input_calls), str(output_calls))])
        wire.query("SELECT id,qty FROM returning_demand ORDER BY id", rows=[("1", "10")])

    q("""CREATE FUNCTION demand_returning_error(bad int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          INSERT INTO returning_demand VALUES (2,20),(3,30),(4,40) RETURNING 10/(bad-id) INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_returning_error(4)", tag=None, state="P0003")
    wire.query("SELECT demand_returning_error(3)", tag=None, state="22012")

    q("""CREATE FUNCTION demand_strict() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          INSERT INTO returning_demand VALUES (2,20),(3,30),(4,40) RETURNING id INTO STRICT n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_strict()", tag=None, state="P0003")
    q("""CREATE FUNCTION demand_skipped() RETURNS bool LANGUAGE plpgsql AS $$
        DECLARE n bigint := 99;
        BEGIN
          INSERT INTO returning_demand VALUES (1,0),(1,0) ON CONFLICT DO NOTHING RETURNING qty INTO n;
          RETURN NOT FOUND AND n IS NULL;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_skipped()", rows=[("t",)])
    wire.query("SELECT id,qty FROM returning_demand ORDER BY id", rows=[("1", "10")])

    wire.query("INSERT INTO returning_demand VALUES (2,20),(3,30),(4,40) RETURNING id",
               tag="INSERT 0 3", rows=[("2",), ("3",), ("4",)])
    q("DELETE FROM returning_demand WHERE id>1", "DELETE 3")

    q("CREATE SEQUENCE returning_before", "CREATE SEQUENCE")
    q("CREATE SEQUENCE returning_after", "CREATE SEQUENCE")
    q("""CREATE FUNCTION returning_before_row() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('returning_before');
          IF NEW.id=9 THEN RETURN NULL; END IF;
          RETURN NEW;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION returning_after_row() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('returning_after'); RETURN NULL; END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_before BEFORE INSERT ON returning_demand "
      "FOR EACH ROW EXECUTE FUNCTION returning_before_row()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_after AFTER INSERT ON returning_demand "
      "FOR EACH ROW EXECUTE FUNCTION returning_after_row()", "CREATE TRIGGER")
    q("CREATE SEQUENCE returning_stmt_before", "CREATE SEQUENCE")
    q("CREATE SEQUENCE returning_stmt_after", "CREATE SEQUENCE")
    q("""CREATE FUNCTION returning_before_statement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('returning_stmt_before'); RETURN NULL; END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION returning_after_statement() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          SELECT count(*) INTO n FROM inserted_rows;
          PERFORM setval('returning_stmt_after',100+n);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_stmt_before BEFORE INSERT ON returning_demand "
      "FOR EACH STATEMENT EXECUTE FUNCTION returning_before_statement()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_stmt_after AFTER INSERT ON returning_demand "
      "REFERENCING NEW TABLE AS inserted_rows FOR EACH STATEMENT "
      "EXECUTE FUNCTION returning_after_statement()", "CREATE TRIGGER")
    wire.query("SELECT nextval('returning_stmt_after')", rows=[("1",)])
    statement_calls = "SELECT currval('returning_stmt_before'),currval('returning_stmt_after')"
    q("""CREATE FUNCTION demand_trigger() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          INSERT INTO returning_demand VALUES (9,90),(10,100),(11,110),(12,120) RETURNING id INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_trigger()", tag=None, state="P0003")
    wire.query("SELECT currval('returning_before'),currval('returning_after')", rows=[("3", "2")])
    wire.query(statement_calls, rows=[("1", "1")])

    q("""CREATE FUNCTION demand_insert_select(wanted int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          INSERT INTO returning_demand SELECT i+19,i*10 FROM generate_series(1,wanted) AS g(i)
            RETURNING id INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_two_inserts", "SAVEPOINT", b"T")
    # A receiver stopping on the final returned row still has not read EOF.
    wire.query("SELECT demand_insert_select(2)", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_two_inserts", "ROLLBACK", b"T")
    wire.query(statement_calls, rows=[("2", "1")], ready=b"T")
    wire.query("SELECT demand_insert_select(0)", rows=[(None,)], ready=b"T")
    wire.query(statement_calls, rows=[("3", "100")], ready=b"T")
    wire.query("SELECT demand_insert_select(1)", rows=[("20",)], ready=b"T")
    wire.query(statement_calls, rows=[("4", "101")], ready=b"T")
    wire.query("INSERT INTO returning_demand VALUES (21,30),(22,40),(23,50) RETURNING id",
               tag="INSERT 0 3", rows=[("21",), ("22",), ("23",)], ready=b"T")
    wire.query(statement_calls, rows=[("5", "103")], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    wire.query("SELECT demand_skipped()", rows=[("t",)])
    wire.query(statement_calls, rows=[("6", "100")])
    wire.query("SELECT id,qty FROM returning_demand ORDER BY id", rows=[("1", "10")])


def verify_update_returning_demand(wire, peer):
    q = wire.command
    q("CREATE TABLE update_demand(id int PRIMARY KEY, qty bigint)", "CREATE TABLE")
    q("INSERT INTO update_demand VALUES (1,10),(2,20),(3,30),(4,40)", "INSERT 0 4")
    q("CREATE INDEX update_demand_qty_idx ON update_demand(qty)", "CREATE INDEX")
    query = "SELECT id,qty FROM update_demand ORDER BY id"
    unchanged = [("1", "10"), ("2", "20"), ("3", "30"), ("4", "40")]
    for name in ("update_predicate", "update_assignment", "update_result", "update_before", "update_after"):
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")
    q("""CREATE FUNCTION demand_update() RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          UPDATE update_demand SET qty=nextval('update_assignment')
            WHERE id>0 AND nextval('update_predicate')>0
            RETURNING nextval('update_result') INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_update()", tag=None, state="P0003")
    calls = "SELECT currval('update_predicate'),currval('update_assignment'),currval('update_result')"
    wire.query(calls, rows=[("2", "2", "2")])
    wire.query(query, rows=unchanged, tag="SELECT 4")

    # The peer's uncommitted update holds the third target row. Reaching the
    # demand on the first two rows must not wait for that lock.
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE update_demand SET qty=qty+100 WHERE id=3", "UPDATE 1", b"T")
    q("SET lock_timeout='2s'", "SET")
    wire.query("SELECT demand_update()", tag=None, state="P0003")
    q("RESET lock_timeout", "RESET")
    peer.command("ROLLBACK", "ROLLBACK")
    wire.query(calls, rows=[("4", "4", "4")])
    wire.query(query, rows=unchanged, tag="SELECT 4")

    q("""CREATE FUNCTION demand_update_error(bad int) RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          UPDATE update_demand SET qty=qty+1 RETURNING 10/(bad-id) INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_update_error(3)", tag=None, state="P0003")
    wire.query("SELECT demand_update_error(2)", tag=None, state="22012")

    q("""CREATE FUNCTION demand_update_once(wanted int) RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          UPDATE update_demand SET qty=qty+1 WHERE id=wanted RETURNING old.qty+new.qty INTO STRICT n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_update_once(99)", tag=None, state="P0002")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_update_demand", "SAVEPOINT", b"T")
    wire.query("SELECT demand_update()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_update_demand", "ROLLBACK", b"T")
    wire.query("SELECT demand_update_once(1)", rows=[("21",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    wire.query(query, rows=unchanged, tag="SELECT 4")

    q("""CREATE FUNCTION update_demand_before() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('update_before');
          IF OLD.id=1 THEN RETURN NULL; END IF;
          RETURN NEW;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION update_demand_after() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('update_after'); RETURN NULL; END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_before BEFORE UPDATE ON update_demand "
      "FOR EACH ROW EXECUTE FUNCTION update_demand_before()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_after AFTER UPDATE ON update_demand "
      "FOR EACH ROW EXECUTE FUNCTION update_demand_after()", "CREATE TRIGGER")
    q("CREATE SEQUENCE update_stmt_before", "CREATE SEQUENCE")
    q("CREATE SEQUENCE update_stmt_after", "CREATE SEQUENCE")
    q("""CREATE FUNCTION update_before_statement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('update_stmt_before'); RETURN NULL; END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION update_after_statement() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE old_count bigint; new_count bigint;
        BEGIN
          SELECT count(*) INTO old_count FROM before_rows;
          SELECT count(*) INTO new_count FROM after_rows;
          PERFORM setval('update_stmt_after',100+10*old_count+new_count);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_stmt_before BEFORE UPDATE ON update_demand "
      "FOR EACH STATEMENT EXECUTE FUNCTION update_before_statement()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_stmt_after AFTER UPDATE ON update_demand "
      "REFERENCING OLD TABLE AS before_rows NEW TABLE AS after_rows FOR EACH STATEMENT "
      "EXECUTE FUNCTION update_after_statement()", "CREATE TRIGGER")
    wire.query("SELECT nextval('update_stmt_after')", rows=[("1",)])
    statement_calls = "SELECT currval('update_stmt_before'),currval('update_stmt_after')"
    wire.query("SELECT demand_update()", tag=None, state="P0003")
    wire.query("SELECT currval('update_before'),currval('update_after')", rows=[("3", "2")])
    wire.query(statement_calls, rows=[("1", "1")])
    wire.query(query, rows=unchanged, tag="SELECT 4")

    q("""CREATE FUNCTION demand_update_two() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          UPDATE update_demand SET qty=qty+1 WHERE id>=2 AND id<=3 RETURNING id INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_two_updates", "SAVEPOINT", b"T")
    wire.query("SELECT demand_update_two()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_two_updates", "ROLLBACK", b"T")
    wire.query(statement_calls, rows=[("2", "1")], ready=b"T")
    wire.query("SELECT demand_update_once(2)", rows=[("41",)], ready=b"T")
    wire.query(statement_calls, rows=[("3", "111")], ready=b"T")
    wire.query("UPDATE update_demand SET qty=qty+1 RETURNING 1", tag="UPDATE 3",
               rows=[("1",), ("1",), ("1",)], ready=b"T")
    wire.query(statement_calls, rows=[("4", "133")], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    wire.query("SELECT demand_update_once(99)", tag=None, state="P0002")
    wire.query(statement_calls, rows=[("5", "100")])

    q("CREATE TABLE update_demand_keys(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE update_demand_references(id int PRIMARY KEY, parent int REFERENCES update_demand_keys(id))",
      "CREATE TABLE")
    q("INSERT INTO update_demand_keys VALUES (1),(2),(3)", "INSERT 0 3")
    q("INSERT INTO update_demand_references VALUES (1,3)", "INSERT 0 1")
    q("""CREATE FUNCTION demand_update_keys() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          UPDATE update_demand_keys SET id=id+10 RETURNING id INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_update_keys()", tag=None, state="P0003")
    wire.query("SELECT id FROM update_demand_keys ORDER BY id", rows=[("1",), ("2",), ("3",)], tag="SELECT 3")
    wire.query("SELECT parent FROM update_demand_references", rows=[("3",)])
    return query, unchanged


def verify_delete_returning_demand(wire, peer):
    q = wire.command
    q("CREATE TABLE delete_demand(id int PRIMARY KEY, qty bigint)", "CREATE TABLE")
    q("CREATE INDEX delete_demand_qty_idx ON delete_demand(qty)", "CREATE INDEX")
    q("INSERT INTO delete_demand VALUES (1,10),(2,20),(3,30),(4,40)", "INSERT 0 4")
    q("CREATE TABLE delete_demand_child(id int PRIMARY KEY, parent int REFERENCES delete_demand(id))",
      "CREATE TABLE")
    q("INSERT INTO delete_demand_child VALUES (1,3)", "INSERT 0 1")
    for name in ("delete_predicate", "delete_result", "delete_before", "delete_after", "delete_transition"):
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")
    query = "SELECT id,qty FROM delete_demand ORDER BY id"
    unchanged = [("1", "10"), ("2", "20"), ("3", "30"), ("4", "40")]
    q("""CREATE FUNCTION demand_delete() RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          DELETE FROM delete_demand WHERE nextval('delete_predicate')>0
            RETURNING nextval('delete_result') INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    calls = "SELECT currval('delete_predicate'),currval('delete_result')"
    wire.query("SELECT demand_delete()", tag=None, state="P0003")
    wire.query(calls, rows=[("2", "2")])
    wire.query(query, rows=unchanged, tag="SELECT 4")

    # References to the actual prefix still raise an FK error, after the
    # RETURNING projections for that prefix have executed.
    q("UPDATE delete_demand_child SET parent=2", "UPDATE 1")
    wire.query("SELECT demand_delete()", tag=None, state="23503")
    wire.query(calls, rows=[("4", "4")])
    wire.query(query, rows=unchanged, tag="SELECT 4")
    q("UPDATE delete_demand_child SET parent=3", "UPDATE 1")

    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE delete_demand SET qty=qty+100 WHERE id=3", "UPDATE 1", b"T")
    q("SET lock_timeout='2s'", "SET")
    wire.query("SELECT demand_delete()", tag=None, state="P0003")
    q("RESET lock_timeout", "RESET")
    peer.command("ROLLBACK", "ROLLBACK")
    wire.query(calls, rows=[("6", "6")])

    q("""CREATE FUNCTION demand_delete_error(bad int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          DELETE FROM delete_demand RETURNING 10/(bad-id) INTO n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_delete_error(3)", tag=None, state="P0003")
    wire.query("SELECT demand_delete_error(2)", tag=None, state="22012")

    q("""CREATE FUNCTION demand_restore_deleted(wanted int) RETURNS int LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO delete_demand VALUES (wanted,99); RETURN wanted; END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION demand_delete_once(wanted int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          DELETE FROM delete_demand WHERE id=wanted RETURNING demand_restore_deleted(id) INTO STRICT n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT demand_delete_once(99)", tag=None, state="P0002")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_delete_demand", "SAVEPOINT", b"T")
    wire.query("SELECT demand_delete()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_delete_demand", "ROLLBACK", b"T")
    wire.query("SELECT demand_delete_once(1)", rows=[("1",)], ready=b"T")
    wire.query("SELECT qty FROM delete_demand WHERE id=1", rows=[("99",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    wire.query(query, rows=unchanged, tag="SELECT 4")
    q("DELETE FROM delete_demand_child", "DELETE 1")

    q("""CREATE FUNCTION delete_demand_before() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('delete_before');
          IF OLD.id=1 THEN RETURN NULL; END IF;
          RETURN OLD;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION delete_demand_after() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('delete_after'); RETURN NULL; END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION delete_demand_transition() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          SELECT count(*) INTO n FROM removed;
          PERFORM setval('delete_transition',n);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_before BEFORE DELETE ON delete_demand "
      "FOR EACH ROW EXECUTE FUNCTION delete_demand_before()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_after AFTER DELETE ON delete_demand "
      "FOR EACH ROW EXECUTE FUNCTION delete_demand_after()", "CREATE TRIGGER")
    q("CREATE TRIGGER demand_transition AFTER DELETE ON delete_demand REFERENCING OLD TABLE AS removed "
      "FOR EACH STATEMENT EXECUTE FUNCTION delete_demand_transition()", "CREATE TRIGGER")
    transition = "SELECT currval('delete_transition')"
    wire.query("SELECT nextval('delete_transition')", rows=[("1",)])
    wire.query("SELECT setval('delete_transition',9)", rows=[("9",)])
    wire.query("SELECT demand_delete()", tag=None, state="P0003")
    wire.query("SELECT currval('delete_before'),currval('delete_after')", rows=[("3", "2")])
    wire.query(transition, rows=[("9",)])
    wire.query(query, rows=unchanged, tag="SELECT 4")
    q("BEGIN", "BEGIN", b"T")
    wire.query("SELECT demand_delete_once(2)", rows=[("2",)], ready=b"T")
    wire.query(transition, rows=[("1",)], ready=b"T")
    wire.query("DELETE FROM delete_demand RETURNING 1", tag="DELETE 3",
               rows=[("1",), ("1",), ("1",)], ready=b"T")
    wire.query(transition, rows=[("3",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q("""CREATE FUNCTION demand_delete_single(wanted int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          DELETE FROM delete_demand WHERE id=wanted RETURNING id INTO STRICT n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    return query, unchanged


def verify_merge_returning_demand(wire, peer, reference):
    from merge_protocol_e2e_test import wait_for_merge_row_lock

    q = wire.command
    q("CREATE TABLE merge_demand(id int PRIMARY KEY, qty bigint)", "CREATE TABLE")
    q("INSERT INTO merge_demand VALUES (1,10),(2,20),(3,30),(4,40)", "INSERT 0 4")
    q("CREATE INDEX merge_demand_qty_idx ON merge_demand(qty)", "CREATE INDEX")
    for name in ("merge_match", "merge_when", "merge_change", "merge_project", "merge_projection_error",
                 "merge_before", "merge_after", "merge_statement", "merge_inserted", "merge_deleted"):
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")

    def function(name, sql, args="", result="bigint"):
        q(f"""CREATE FUNCTION {name}({args}) RETURNS {result} LANGUAGE plpgsql AS $$
            DECLARE n {result};
            BEGIN {sql} INTO n; RETURN n; END $$""", "CREATE FUNCTION")

    query = "SELECT id,qty FROM merge_demand ORDER BY id"
    committed = [("1", "10"), ("2", "20"), ("3", "30"), ("4", "40")]
    update = """MERGE INTO merge_demand t USING (VALUES (1),(2),(3),(4)) s(id)
        ON t.id=s.id AND nextval('merge_match')>0
        WHEN MATCHED AND nextval('merge_when')>0 THEN UPDATE SET qty=nextval('merge_change')
        RETURNING nextval('merge_project')"""
    function("demand_merge", update)
    counters = "SELECT currval('merge_match'),currval('merge_when'),currval('merge_change'),currval('merge_project')"
    wire.query("SELECT demand_merge()", tag=None, state="P0003")
    wire.query(counters, rows=[("2", "2", "2", "2")])
    wire.query(query, tag="SELECT 4", rows=committed)

    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE merge_demand SET qty=333 WHERE id=3", "UPDATE 1", b"T")
    q("SET lock_timeout='2s'", "SET")
    wire.query("SELECT demand_merge()", tag=None, state="P0003")
    q("RESET lock_timeout", "RESET")
    peer.command("ROLLBACK", "ROLLBACK")
    wire.query(counters, rows=[("4", "4", "4", "4")])

    function("demand_merge_recheck", """MERGE INTO merge_demand t USING (VALUES (1)) s(id) ON t.id=s.id
        WHEN MATCHED AND t.qty<100 THEN UPDATE SET qty=t.qty+1
        WHEN MATCHED THEN UPDATE SET qty=t.qty+5 RETURNING t.qty""")
    pid_rows = wire.client.simple_query(wire.sock, "SELECT pg_backend_pid()") if reference else None
    pid = int(wire.client.data_row_values(pid_rows)[0][0]) if pid_rows else None
    q("SET lock_timeout='8s'", "SET")
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE merge_demand SET qty=110 WHERE id=1", "UPDATE 1", b"T")
    recheck = "SELECT demand_merge_recheck()"
    described = []
    if wire.extended:
        wire.sock.sendall(wire.parse(recheck) + wire.bind() + wire.describe_portal() + wire.packet(b"H"))
        described = [wire.client.read_message(wire.sock) for _ in range(3)]
        assert [kind for kind, _ in described] == [b"1", b"2", b"T"], described
        wire.sock.sendall(wire.execute() + wire.packet(b"S"))
    else:
        wire.sock.sendall(wire.packet(b"Q", recheck.encode() + b"\0"))
    wait_for_merge_row_lock(runner, wire.client, peer.sock, wire.sock, "merge_demand", pid)
    peer.command("COMMIT", "COMMIT")
    wire.check(recheck, described + wire.client.read_until_ready(wire.sock), rows=[("115",)])
    q("RESET lock_timeout", "RESET")
    q("UPDATE merge_demand SET qty=10 WHERE id=1", "UPDATE 1")

    function("demand_merge_error", """MERGE INTO merge_demand t USING (VALUES (1),(2),(3)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1
        RETURNING CASE WHEN nextval('merge_projection_error')=bad THEN 10/(t.id-t.id) ELSE t.id END""",
        args="bad int")
    wire.query("SELECT demand_merge_error(3)", tag=None, state="P0003")
    wire.query("SELECT currval('merge_projection_error')", rows=[("2",)])
    wire.query("SELECT demand_merge_error(4)", tag=None, state="22012")
    wire.query("SELECT currval('merge_projection_error')", rows=[("4",)])

    function("demand_merge_cte", """WITH incoming(id) AS (VALUES (1),(2),(3))
        MERGE INTO merge_demand t USING incoming s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=nextval('merge_change') RETURNING nextval('merge_project')""")
    wire.query("SELECT demand_merge_cte()", tag=None, state="P0003")
    wire.query("SELECT currval('merge_change'),currval('merge_project')", rows=[("6", "6")])

    q("""CREATE FUNCTION merge_before_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('merge_before');
          IF OLD.id=1 THEN RETURN NULL; END IF;
          RETURN NEW;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION merge_stmt_after() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          SELECT count(*) INTO n FROM changed;
          PERFORM setval('merge_statement',100+n);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER merge_before BEFORE UPDATE ON merge_demand "
      "FOR EACH ROW EXECUTE FUNCTION merge_before_update()", "CREATE TRIGGER")
    for event, name in (("UPDATE", "merge_after"), ("INSERT", "merge_inserted"), ("DELETE", "merge_deleted")):
        q(f"""CREATE FUNCTION count_{name}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM nextval('{name}'); RETURN NULL; END $$""", "CREATE FUNCTION")
        q(f"CREATE TRIGGER after_{event.lower()} AFTER {event} ON merge_demand "
          f"FOR EACH ROW EXECUTE FUNCTION count_{name}()", "CREATE TRIGGER")
    q("CREATE TRIGGER merge_after_stmt AFTER UPDATE ON merge_demand "
      "REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION merge_stmt_after()", "CREATE TRIGGER")
    wire.query("SELECT nextval('merge_statement')", rows=[("1",)])

    function("demand_merge_mixed", """MERGE INTO merge_demand t USING (VALUES (1),(4),(9)) s(id) ON t.id=s.id
        WHEN MATCHED AND s.id=1 THEN DO NOTHING
        WHEN MATCHED THEN DELETE
        WHEN NOT MATCHED THEN INSERT VALUES (s.id,90)
        RETURNING t.id""")
    wire.query("SELECT demand_merge_mixed()", tag=None, state="P0003")
    wire.query("SELECT currval('merge_inserted'),currval('merge_deleted')", rows=[("1", "1")])
    function("demand_merge_by_source", """MERGE INTO merge_demand t USING (SELECT 99 AS id WHERE false) s
        ON t.id=s.id WHEN NOT MATCHED BY SOURCE THEN DELETE RETURNING t.id""")
    wire.query("SELECT demand_merge_by_source()", tag=None, state="P0003")
    wire.query("SELECT currval('merge_deleted')", rows=[("3",)])

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_merge_demand", "SAVEPOINT", b"T")
    wire.query("SELECT demand_merge()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_merge_demand", "ROLLBACK", b"T")
    trigger_counters = "SELECT currval('merge_before'),currval('merge_after'),currval('merge_statement')"
    wire.query(trigger_counters, rows=[("3", "2", "1")], ready=b"T")
    wire.query(query, tag="SELECT 4", rows=committed, ready=b"T")
    wire.query(update.rsplit("RETURNING", 1)[0] + "RETURNING 1", tag="MERGE 3",
               rows=[("1",), ("1",), ("1",)], ready=b"T")
    wire.query(trigger_counters, rows=[("7", "5", "103")], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    function("demand_merge_one", """MERGE INTO merge_demand t USING (VALUES (2)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.qty""")
    return query, committed


def verify_merge_target_demand(wire, reference, peer):
    from merge_protocol_e2e_test import wait_for_merge_row_lock

    q = wire.command
    q("CREATE TABLE merge_target_demand(id bigint PRIMARY KEY, qty int, label text)", "CREATE TABLE")
    q("INSERT INTO merge_target_demand VALUES ('-9223372036854775808'::bigint,10,'first'),"
      "(5,50,'five'),(7,70,'seven'),(9223372036854775807,20,'last')", "INSERT 0 4")
    query = "SELECT id,qty,label FROM merge_target_demand ORDER BY id"
    committed = [("-9223372036854775808", "10", "first"), ("5", "50", "five"),
                 ("7", "70", "seven"), ("9223372036854775807", "20", "last")]

    def function(name, statement, result="bigint"):
        q(f"""CREATE FUNCTION {name}() RETURNS {result} LANGUAGE plpgsql AS $$
            DECLARE v {result}; BEGIN {statement} INTO v; RETURN v; END $$""", "CREATE FUNCTION")

    function("demand_target_two", """MERGE INTO merge_target_demand t
        USING (VALUES ('-9223372036854775808'::bigint),(9223372036854775807)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id""")
    function("demand_target_rekey", """MERGE INTO merge_target_demand t
        USING (VALUES (5::bigint),(1000)) s(id) ON t.id=s.id
        WHEN MATCHED AND s.id=5 THEN UPDATE SET id=1000
        WHEN MATCHED THEN UPDATE SET qty=-1 RETURNING t.label""", "text")
    function("demand_target_repeated", """MERGE INTO merge_target_demand t
        USING (VALUES (5::bigint),(5)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET id=1000 RETURNING t.id""")
    function("demand_target_insert", """MERGE INTO merge_target_demand t
        USING (VALUES (1000::bigint,1),(1000,2)) s(id,ord) ON t.id=s.id
        WHEN NOT MATCHED AND s.ord=1 THEN INSERT VALUES(s.id,100,'added')
        WHEN MATCHED THEN UPDATE SET qty=-1 RETURNING t.id""")
    function("demand_target_null", """MERGE INTO merge_target_demand t
        USING (VALUES (NULL::bigint)) s(id)
        ON t.id=s.id AND CASE WHEN t.id=7 THEN 1/(t.qty-t.qty)=0 ELSE true END
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id""")
    function("demand_target_stale", """MERGE INTO merge_target_demand t
        USING (VALUES (7::bigint)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id""")
    function("demand_target_missing", """MERGE INTO merge_target_demand t
        USING (VALUES (5::bigint),(500),(7)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id""")
    function("demand_target_missing_insert", """MERGE INTO merge_target_demand t
        USING (VALUES (900::bigint,1),(900,2)) s(id,ord) ON t.id=s.id
        WHEN NOT MATCHED AND s.ord=1 THEN INSERT VALUES(s.id,100,'added')
        WHEN MATCHED THEN UPDATE SET qty=-1 RETURNING t.id""")
    function("demand_target_all_missing", """MERGE INTO merge_target_demand t
        USING (SELECT id FROM generate_series(900,915) g(id)) s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id""")

    def target_reads():
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        row = next(row for row in rows if row[fields.index("relname")] == "merge_target_demand")
        return tuple(int(row[fields.index(name)]) for name in ("seq_tup_read", "idx_tup_fetch"))

    def counted(before, expected):
        actual = tuple(end - start for start, end in zip(before, target_reads()))
        assert actual == expected, (actual, expected)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_target", "SAVEPOINT", b"T")
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_two()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    if not reference:
        counted(before, (0, 2))
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_missing()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    if not reference:
        counted(before, (0, 2))
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_missing_insert()", rows=[("900",)], ready=b"T")
    if not reference:
        counted(before, (0, 0))
    wire.query("SELECT qty FROM merge_target_demand WHERE id=900", rows=[("100",)], ready=b"T")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_all_missing()", rows=[(None,)], ready=b"T")
    if not reference:
        counted(before, (4, 0))
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_rekey()", rows=[("five",)], ready=b"T")
    if not reference:
        counted(before, (4, 1))
    wire.query("SELECT qty,label FROM merge_target_demand WHERE id=1000", rows=[("50", "five")], ready=b"T")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    wire.query("SELECT demand_target_repeated()", tag=None, state="21000", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    wire.query("SELECT demand_target_insert()", rows=[("1000",)], ready=b"T")
    wire.query("SELECT qty,label FROM merge_target_demand WHERE id=1000", rows=[("100", "added")], ready=b"T")
    q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    if not reference:
        # The left side of AND is UNKNOWN. A residual error on the right
        # still has to be evaluated under the executor's heap semantics.
        wire.query("SELECT demand_target_null()", tag=None, state="22012", ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_target", "ROLLBACK", b"T")
    wire.query(query, tag="SELECT 4", rows=committed, ready=b"T")
    q("COMMIT", "COMMIT")

    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query("SELECT qty FROM merge_target_demand WHERE id=7", rows=[("70",)], ready=b"T")
    peer.command("UPDATE merge_target_demand SET id=700,qty=71 WHERE id=7", "UPDATE 1")
    wire.query("SELECT demand_target_stale()", tag=None, state="40001", ready=b"E")
    q("ROLLBACK", "ROLLBACK")
    peer.command("UPDATE merge_target_demand SET id=7,qty=70 WHERE id=700", "UPDATE 1")

    pid_rows = wire.client.simple_query(wire.sock, "SELECT pg_backend_pid()") if reference else None
    pid = int(wire.client.data_row_values(pid_rows)[0][0]) if pid_rows else None
    q("SET lock_timeout='8s'", "SET")
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("DELETE FROM merge_target_demand WHERE id=7", "DELETE 1", b"T")
    q("BEGIN", "BEGIN", b"T")
    statement = "SELECT demand_target_stale()"
    described = []
    if wire.extended:
        wire.sock.sendall(wire.parse(statement) + wire.bind() + wire.describe_portal() + wire.packet(b"H"))
        described = [wire.client.read_message(wire.sock) for _ in range(3)]
        assert [kind for kind, _ in described] == [b"1", b"2", b"T"], described
        packet = wire.execute() + wire.packet(b"S")
    else:
        packet = wire.packet(b"Q", statement.encode() + b"\0")
    wire.sock.sendall(packet)
    wait_for_merge_row_lock(runner, wire.client, peer.sock, wire.sock, "merge_target_demand", pid)
    peer.command("ROLLBACK", "ROLLBACK")
    wire.check(statement, described + wire.client.read_until_ready(wire.sock), rows=[("7",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q("RESET lock_timeout", "RESET")

    q("""CREATE FUNCTION demand_target_move_next() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN UPDATE merge_target_demand SET id=700 WHERE id=7; RETURN NEW; END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_target_move_next BEFORE UPDATE ON merge_target_demand "
      "FOR EACH ROW WHEN (OLD.id=5) EXECUTE FUNCTION demand_target_move_next()", "CREATE TRIGGER")
    before = target_reads() if not reference else None
    wire.query("SELECT demand_target_missing()", tag=None, state="27000")
    if not reference:
        counted(before, (0, 2))
    q("DROP TRIGGER demand_target_move_next ON merge_target_demand", "DROP TRIGGER")
    wire.query(query, rows=committed, tag="SELECT 4")
    return query, committed


def verify_merge_secondary_demand(wire, reference, peer):
    from random import Random

    q = wire.command
    q("CREATE TABLE merge_secondary_demand(id int PRIMARY KEY, k bigint, qty int, note text)", "CREATE TABLE")
    wide = "".join(Random(321).choices("0123456789abcdefghijklmnopqrstuvwxyz", k=9000))
    q("INSERT INTO merge_secondary_demand VALUES (1,5,10,'one'),"
      f"(2,5,20,'{wide}'),(3,7,30,'three'),(4,7,40,'four'),(5,NULL,50,NULL)", "INSERT 0 5")
    q("CREATE INDEX merge_secondary_demand_idx ON merge_secondary_demand(k DESC)", "CREATE INDEX")
    query = "SELECT id,k,qty FROM merge_secondary_demand ORDER BY id"
    committed = [("1", "5", "10"), ("2", "5", "20"), ("3", "7", "30"), ("4", "7", "40"), ("5", None, "50")]

    def function(name, source, clauses, returning="t.id", result="int", join="t.k=s.k"):
        q(f"""CREATE FUNCTION {name}() RETURNS {result} LANGUAGE plpgsql AS $$
            DECLARE v {result}; BEGIN
              MERGE INTO merge_secondary_demand t USING ({source}) s(k) ON {join}
              {clauses} RETURNING {returning} INTO v;
              RETURN v;
            END $$""", "CREATE FUNCTION")

    update = "WHEN MATCHED THEN UPDATE SET qty=t.qty+1"
    function("demand_secondary_two", "VALUES (5::bigint)", update)
    function("demand_secondary_repeat", "VALUES (5::bigint),(5)",
             "WHEN MATCHED AND t.id=1 THEN UPDATE SET qty=t.qty+1")
    function("demand_secondary_one", "VALUES (5::bigint)",
             "WHEN MATCHED AND t.id=2 THEN UPDATE SET qty=t.qty+1",
             "t.qty::text || ':' || length(t.note)::text", "text")
    function("demand_secondary_move", "VALUES (5::bigint),(999),(7)",
             """WHEN MATCHED AND s.k=5 AND t.id=1 THEN UPDATE SET k=7,qty=t.qty+1
                WHEN MATCHED AND s.k=7 THEN UPDATE SET qty=t.qty+1""")
    function("demand_secondary_old", "VALUES (5::bigint),(7)",
             "WHEN MATCHED AND t.id IN (1,3) THEN UPDATE SET qty=t.qty+1")
    function("demand_secondary_stale", "VALUES (7::bigint)",
             "WHEN MATCHED AND t.id=3 THEN UPDATE SET qty=t.qty+1")
    function("demand_secondary_null", "VALUES (999::bigint)", update,
             join="t.k=s.k AND CASE WHEN t.id=5 THEN 1/(t.qty-t.qty)=0 ELSE true END")

    def reads(table="merge_secondary_demand"):
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        row = next(row for row in rows if row[fields.index("relname")] == table)
        return tuple(int(row[fields.index(name)]) for name in ("seq_tup_read", "idx_tup_fetch"))

    def counted(before, expected):
        actual = tuple(end - start for start, end in zip(before, reads()))
        assert actual == expected, (actual, expected)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_secondary", "SAVEPOINT", b"T")
    for name, state, indexed in (("two", "P0003", 2), ("repeat", "21000", 2), ("move", "P0003", 4)):
        before = reads() if not reference else None
        wire.query(f"SELECT demand_secondary_{name}()", tag=None, state=state, ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_secondary", "ROLLBACK", b"T")
        if not reference:
            counted(before, (0, indexed))
        wire.query(query, rows=committed, tag="SELECT 5", ready=b"T")
    before = reads() if not reference else None
    wire.query("SELECT demand_secondary_one()", rows=[("21:9000",)], ready=b"T")
    if not reference:
        counted(before, (0, 2))
        q("ROLLBACK TO SAVEPOINT before_secondary", "ROLLBACK", b"T")
        wire.query("SELECT demand_secondary_null()", tag=None, state="22012", ready=b"E")
    q("ROLLBACK", "ROLLBACK")

    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query("SELECT k FROM merge_secondary_demand WHERE id=3", rows=[("7",)], ready=b"T")
    peer.command("UPDATE merge_secondary_demand SET k=70 WHERE id=3", "UPDATE 1")
    wire.query("SELECT demand_secondary_stale()", tag=None, state="40001", ready=b"E")
    q("ROLLBACK", "ROLLBACK")
    peer.command("UPDATE merge_secondary_demand SET k=7 WHERE id=3", "UPDATE 1")

    q("""CREATE FUNCTION demand_secondary_move_next() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN UPDATE merge_secondary_demand SET k=70 WHERE id=3; RETURN NEW; END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER demand_secondary_move_next BEFORE UPDATE ON merge_secondary_demand "
      "FOR EACH ROW WHEN (OLD.id=1) EXECUTE FUNCTION demand_secondary_move_next()", "CREATE TRIGGER")
    before = reads() if not reference else None
    wire.query("SELECT demand_secondary_old()", tag=None, state="27000")
    if not reference:
        counted(before, (0, 4))
    q("DROP TRIGGER demand_secondary_move_next ON merge_secondary_demand", "DROP TRIGGER")
    q("DROP INDEX merge_secondary_demand_idx", "DROP INDEX")
    q("CREATE INDEX merge_secondary_demand_partial ON merge_secondary_demand(k) WHERE id=1", "CREATE INDEX")
    wire.query("SELECT demand_secondary_two()", tag=None, state="P0003")
    q("DROP INDEX merge_secondary_demand_partial", "DROP INDEX")
    q("CREATE INDEX merge_secondary_demand_idx ON merge_secondary_demand(k DESC)", "CREATE INDEX")
    wire.query(query, rows=committed, tag="SELECT 5")

    q("CREATE TABLE merge_secondary_many(k int NOT NULL, qty int)", "CREATE TABLE")
    q("INSERT INTO merge_secondary_many SELECT i,0 FROM generate_series(1,16) AS g(i)", "INSERT 0 16")
    q("CREATE INDEX merge_secondary_many_idx ON merge_secondary_many(k)", "CREATE INDEX")
    q("""CREATE FUNCTION demand_secondary_many() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE v int; BEGIN
          MERGE INTO merge_secondary_many t USING (SELECT k FROM generate_series(1,16) g(k)) s ON t.k=s.k
          WHEN MATCHED AND t.qty<0 THEN UPDATE SET qty=1 RETURNING t.k INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")

    def check_many(indexed):
        before = reads("merge_secondary_many") if not reference else None
        wire.query("SELECT demand_secondary_many()", rows=[(None,)])
        if not reference:
            after = reads("merge_secondary_many")
            delta = tuple(end - start for start, end in zip(before, after))
            assert delta == (16, indexed), (before, after, delta, indexed)

    check_many(8)
    # Only the peer sees a matching update. Its uncommitted key change
    # prevents a complete lookup in the current secondary index.
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE merge_secondary_many SET k=9, qty=-1 WHERE k=8", "UPDATE 1", b"T")
    check_many(0)
    peer.command("ROLLBACK", "ROLLBACK")
    check_many(8)

    if not reference:
        # Each stats read starts a transaction and opens the commit log.
        # The lookup may fall back, but neither side may block the other.
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event

        done = Event()

        def read_stats():
            while True:
                rows, state, message, _, _ = runner.decode_wire_result(
                    peer.client.simple_query(peer.sock, "SELECT * FROM pg_stat_tables"))
                assert state is None and rows, (state, message)
                if done.is_set():
                    return

        with ThreadPoolExecutor(max_workers=1) as pool:
            reader = pool.submit(read_stats)
            try:
                for _ in range(8):
                    wire.query("SELECT demand_secondary_many()", rows=[(None,)])
            finally:
                done.set()
            reader.result()
        check_many(8)
    return query, committed


def verify_merge_heap_demand(wire, reference, peer):
    from merge_protocol_e2e_test import wait_for_merge_row_lock

    q = wire.command
    q("CREATE TABLE merge_heap_demand(id int PRIMARY KEY, grp bigint NOT NULL, qty int, padding text)",
      "CREATE TABLE")
    q("INSERT INTO merge_heap_demand SELECT i,CASE WHEN i=2 THEN 5 ELSE 17 END,i*10,repeat('x',640) "
      "FROM generate_series(1,40) g(i)", "INSERT 0 40")
    q("CREATE INDEX merge_heap_demand_grp ON merge_heap_demand(grp)", "CREATE INDEX")
    query = "SELECT id,qty FROM merge_heap_demand ORDER BY id"
    committed = [(str(i), str(i * 10)) for i in range(1, 41)]

    def function(name, source, names, condition, branches, returning="t.id"):
        q(f"""CREATE FUNCTION demand_heap_{name}() RETURNS int LANGUAGE plpgsql AS $$
            DECLARE v int; BEGIN
              MERGE INTO merge_heap_demand t USING ({source}) s({names}) ON {condition}
              {branches} RETURNING {returning} INTO v;
              RETURN v;
            END $$""", "CREATE FUNCTION")

    update = "WHEN MATCHED THEN UPDATE SET qty=t.qty+1"
    function("skip", "VALUES (1)", "id", "t.id>=s.id",
             "WHEN MATCHED AND t.id<>1 THEN UPDATE SET qty=t.qty+1")
    function("later", "VALUES (1),(2)", "id", "t.id=s.id+1", update)
    function("repeat", "VALUES (1),(1)", "id", "t.id=s.id+1", update)
    function("insert", "VALUES (50,1),(50,2)", "id,phase", "t.id=s.id+50",
             "WHEN NOT MATCHED AND s.phase=1 THEN INSERT VALUES(100,17,123,'new') "
             "WHEN MATCHED THEN UPDATE SET qty=-1")
    function("dense", "VALUES (5::bigint),(17)", "grp", "t.grp=s.grp",
             "WHEN MATCHED AND t.id>=2 THEN UPDATE SET qty=t.qty+1")
    function("wait", "VALUES (2,40)", "near_id,far_id", "t.id=s.near_id OR t.id=s.far_id", update)
    function("one", "VALUES (1)", "id", "t.id=s.id+1", update, "t.qty")

    def reads():
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        row = next(row for row in rows if row[fields.index("relname")] == "merge_heap_demand")
        return tuple(int(row[fields.index(name)]) for name in ("seq_tup_read", "idx_tup_fetch"))

    def counted(before, expected):
        actual = tuple(end - start for start, end in zip(before, reads()))
        assert actual == expected, (actual, expected)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_heap", "SAVEPOINT", b"T")
    for name, state, expected_reads in (("skip", "P0003", (3, 0)), ("later", "P0003", (40, 0)),
                                        ("repeat", "21000", (40, 0)), ("dense", "P0003", (3, 1))):
        before = reads() if not reference else None
        wire.query(f"SELECT demand_heap_{name}()", tag=None, state=state, ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_heap", "ROLLBACK", b"T")
        if not reference:
            counted(before, expected_reads)
        wire.query(query, rows=committed, tag="SELECT 40", ready=b"T")
    before = reads() if not reference else None
    wire.query("SELECT demand_heap_insert()", rows=[("100",)], ready=b"T")
    if not reference:
        counted(before, (40, 0))
    wire.query("SELECT qty FROM merge_heap_demand WHERE id=100", rows=[("123",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    pid_rows = wire.client.simple_query(wire.sock, "SELECT pg_backend_pid()") if reference else None
    pid = int(wire.client.data_row_values(pid_rows)[0][0]) if pid_rows else None
    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    q("SET LOCAL lock_timeout='8s'", "SET", b"T")
    wire.query("SELECT qty FROM merge_heap_demand WHERE id=40", rows=[("400",)], ready=b"T")
    peer.command("BEGIN", "BEGIN", b"T")
    peer.query("SELECT id FROM merge_heap_demand WHERE id=2 FOR UPDATE", rows=[("2",)], ready=b"T")
    peer.command("UPDATE merge_heap_demand SET id=1040 WHERE id=40", "UPDATE 1", b"T")
    statement = "SELECT demand_heap_wait()"
    described = []
    if wire.extended:
        wire.sock.sendall(wire.parse(statement) + wire.bind() + wire.describe_portal() + wire.packet(b"H"))
        described = [wire.client.read_message(wire.sock) for _ in range(3)]
        assert [kind for kind, _ in described] == [b"1", b"2", b"T"], described
        packet = wire.execute() + wire.packet(b"S")
    else:
        packet = wire.packet(b"Q", statement.encode() + b"\0")
    wire.sock.sendall(packet)
    wait_for_merge_row_lock(runner, wire.client, peer.sock, wire.sock, "merge_heap_demand", pid)
    peer.command("COMMIT", "COMMIT")
    wire.check(statement, described + wire.client.read_until_ready(wire.sock), tag=None, state="40001", ready=b"E")
    q("ROLLBACK", "ROLLBACK")
    peer.command("UPDATE merge_heap_demand SET id=40 WHERE id=1040", "UPDATE 1")
    wire.query(query, rows=committed, tag="SELECT 40")
    return query, committed


def verify_merge_inherited_demand(wire, reference, peer):
    from merge_protocol_e2e_test import wait_for_merge_row_lock

    q = wire.command
    if reference:
        q("SET client_min_messages=warning", "SET")
    q("CREATE TABLE inherited_demand(id int PRIMARY KEY, qty int, "
      "score int GENERATED ALWAYS AS (qty*2) VIRTUAL)", "CREATE TABLE")
    q("CREATE TABLE inherited_demand_a(label text, score int GENERATED ALWAYS AS (qty*3) VIRTUAL) "
      "INHERITS(inherited_demand)", "CREATE TABLE")
    q("CREATE TABLE inherited_demand_b(zone int) INHERITS(inherited_demand)", "CREATE TABLE")
    q("CREATE TABLE inherited_demand_leaf(tag text, score int GENERATED ALWAYS AS (qty*4) VIRTUAL) "
      "INHERITS(inherited_demand_a,inherited_demand_b)", "CREATE TABLE")
    if reference:
        q("RESET client_min_messages", "RESET")
    q("INSERT INTO inherited_demand(id,qty) VALUES (1,10),(2,20),(3,30)", "INSERT 0 3")
    q("INSERT INTO inherited_demand_a(id,qty,label) VALUES (1,101,'a1'),(10,110,'a10'),(11,111,'a11')", "INSERT 0 3")
    q("INSERT INTO inherited_demand_b(id,qty,zone) VALUES (20,200,2)", "INSERT 0 1")
    q("INSERT INTO inherited_demand_leaf(id,qty,label,zone,tag) VALUES (30,300,'leaf',3,'single')", "INSERT 0 1")
    query = "SELECT id,qty FROM inherited_demand ORDER BY id,qty"
    committed = [("1", "10"), ("1", "101"), ("2", "20"), ("3", "30"), ("10", "110"),
                 ("11", "111"), ("20", "200"), ("30", "300")]

    def function(name, source, condition, branches, returning="t.id", result="int"):
        q(f"""CREATE FUNCTION demand_inherited_{name}() RETURNS {result} LANGUAGE plpgsql AS $$
            DECLARE v {result}; BEGIN
              MERGE INTO inherited_demand t USING ({source}) s(k) ON {condition}
              {branches} RETURNING {returning} INTO v;
              RETURN v;
            END $$""", "CREATE FUNCTION")

    update = "WHEN MATCHED THEN UPDATE SET qty=t.qty+1"
    function("parent_prefix", "VALUES (1)", "t.id>=s.k", update)
    function("child_prefix", "VALUES (10)", "t.id>=s.k", update)
    function("mixed", "VALUES (1)", "t.id=s.k", update)
    function("repeat", "VALUES (30),(30)", "t.id=s.k", update)
    function("one", "VALUES (10)", "t.id=s.k", update,
             "old.qty::text || ':' || new.qty::text || ':' || new.score::text", "text")
    function("insert", "VALUES (150)", "t.id=s.k", "WHEN NOT MATCHED THEN INSERT(id,qty) VALUES(s.k,42)")
    function("wait", "VALUES (10)", "t.id=s.k",
             "WHEN MATCHED AND t.qty<100 THEN UPDATE SET qty=t.qty+4 " + update, "t.qty")

    def reads(columns=("seq_tup_read",)):
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        counts = {row[fields.index("relname")]: row for row in rows}
        return tuple(int(counts[t][fields.index(column)])
                     for t in ("inherited_demand", "inherited_demand_a", "inherited_demand_b", "inherited_demand_leaf")
                     for column in columns)

    def counted(before, expected, columns=("seq_tup_read",)):
        actual = tuple(end - start for start, end in zip(before, reads(columns)))
        assert actual == expected, (actual, expected)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_inherited", "SAVEPOINT", b"T")
    for name, state, scanned in (("parent_prefix", "P0003", (2, 0, 0, 0)),
                                 ("child_prefix", "P0003", (3, 3, 0, 0)),
                                 ("mixed", "P0003", (0, 1, 0, 0)),
                                 ("repeat", "21000", (0, 3, 1, 1))):
        before = reads() if not reference else None
        wire.query(f"SELECT demand_inherited_{name}()", tag=None, state=state, ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_inherited", "ROLLBACK", b"T")
        if not reference:
            counted(before, scanned)
        wire.query(query, rows=committed, tag="SELECT 8", ready=b"T")
    before = reads() if not reference else None
    wire.query("SELECT demand_inherited_one()", rows=[("110:111:222",)], ready=b"T")
    if not reference:
        counted(before, (0, 3, 1, 1))
    wire.query("SELECT label,score FROM ONLY inherited_demand_a WHERE id=10", rows=[("a10", "333")], ready=b"T")
    wire.query("SELECT demand_inherited_insert()", rows=[("150",)], ready=b"T")
    wire.query("SELECT qty FROM ONLY inherited_demand WHERE id=150", rows=[("42",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    pid_rows = wire.client.simple_query(wire.sock, "SELECT pg_backend_pid()") if reference else None
    pid = int(wire.client.data_row_values(pid_rows)[0][0]) if pid_rows else None
    q("SET lock_timeout='8s'", "SET")
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE ONLY inherited_demand_a SET qty=80 WHERE id=10", "UPDATE 1", b"T")
    statement = "SELECT demand_inherited_wait()"
    described = []
    if wire.extended:
        wire.sock.sendall(wire.parse(statement) + wire.bind() + wire.describe_portal() + wire.packet(b"H"))
        described = [wire.client.read_message(wire.sock) for _ in range(3)]
        assert [kind for kind, _ in described] == [b"1", b"2", b"T"], described
        packet = wire.execute() + wire.packet(b"S")
    else:
        packet = wire.packet(b"Q", statement.encode() + b"\0")
    wire.sock.sendall(packet)
    wait_for_merge_row_lock(runner, wire.client, peer.sock, wire.sock, "inherited_demand_a", pid)
    peer.command("COMMIT", "COMMIT")
    wire.check(statement, described + wire.client.read_until_ready(wire.sock), rows=[("84",)])
    q("RESET lock_timeout", "RESET")
    peer.command("UPDATE ONLY inherited_demand_a SET qty=110 WHERE id=10", "UPDATE 1")

    q("CREATE INDEX inherited_demand_a_id ON inherited_demand_a(id)", "CREATE INDEX")
    q("CREATE INDEX inherited_demand_leaf_id ON inherited_demand_leaf(id)", "CREATE INDEX")
    function("fallback", "VALUES (10),(NULL::int),(10)", "t.id=s.k AND t.qty>=0", update)
    q("""CREATE FUNCTION demand_inherited_only() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE v int; BEGIN
          MERGE INTO ONLY inherited_demand t USING (VALUES (1)) s(id) ON t.id=s.id
          WHEN MATCHED THEN UPDATE SET qty=t.qty+1 RETURNING t.qty INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")
    columns = ("seq_tup_read", "idx_tup_fetch")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_inherited_index", "SAVEPOINT", b"T")
    for name, state, scanned in (("mixed", "P0003", (0, 1, 0, 1, 0, 0, 0, 0)),
                                 ("repeat", "21000", (0, 0, 0, 0, 1, 0, 0, 1)),
                                 ("fallback", "21000", (3, 0, 3, 1, 1, 0, 1, 0))):
        before = reads(columns) if not reference else None
        wire.query(f"SELECT demand_inherited_{name}()", tag=None, state=state, ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_inherited_index", "ROLLBACK", b"T")
        if not reference:
            counted(before, scanned, columns)
        wire.query(query, rows=committed, tag="SELECT 8", ready=b"T")
    before = reads(columns) if not reference else None
    wire.query("SELECT demand_inherited_only()", rows=[("11",)], ready=b"T")
    if not reference:
        counted(before, (0, 1, 0, 0, 0, 0, 0, 0), columns)
    q("ROLLBACK", "ROLLBACK")

    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query("SELECT qty FROM ONLY inherited_demand_a WHERE id=10", rows=[("110",)], ready=b"T")
    peer.command("UPDATE ONLY inherited_demand_a SET id=1000 WHERE id=10", "UPDATE 1")
    wire.query("SELECT demand_inherited_one()", tag=None, state="40001", ready=b"E")
    q("ROLLBACK", "ROLLBACK")
    peer.command("UPDATE ONLY inherited_demand_a SET id=10 WHERE id=1000", "UPDATE 1")

    q("DROP INDEX inherited_demand_a_id", "DROP INDEX")
    q("CREATE INDEX inherited_demand_a_partial ON inherited_demand_a(id) WHERE qty<100", "CREATE INDEX")
    before = reads(columns) if not reference else None
    wire.query("SELECT demand_inherited_mixed()", tag=None, state="P0003")
    if not reference:
        counted(before, (0, 1, 1, 0, 0, 0, 0, 0), columns)
    q("DROP INDEX inherited_demand_a_partial", "DROP INDEX")
    q("CREATE INDEX inherited_demand_a_id ON inherited_demand_a(id)", "CREATE INDEX")
    wire.query(query, rows=committed, tag="SELECT 8")
    return query, committed


def verify_merge_by_source_demand(wire, reference, peer):
    from merge_protocol_e2e_test import wait_for_merge_row_lock

    q = wire.command
    q("CREATE TABLE by_source_parent(id int PRIMARY KEY, qty int, padding text)", "CREATE TABLE")
    q("CREATE TABLE by_source_child(label text) INHERITS(by_source_parent)", "CREATE TABLE")
    q("CREATE TABLE by_source_last(label text) INHERITS(by_source_parent)", "CREATE TABLE")
    q("INSERT INTO by_source_parent VALUES (1,10,'a'),(2,20,'b'),(3,30,'c')", "INSERT 0 3")
    q("INSERT INTO by_source_child VALUES (1,100,'d','duplicate'),(20,200,'e','child'),(21,210,'f','child')",
      "INSERT 0 3")
    q("INSERT INTO by_source_last VALUES (40,400,'g','last')", "INSERT 0 1")
    q("CREATE INDEX by_source_child_id ON by_source_child(id)", "CREATE INDEX")
    q("CREATE TABLE by_source_values(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    q("INSERT INTO by_source_values VALUES (3,30)", "INSERT 0 1")
    query = "SELECT id,qty FROM by_source_parent ORDER BY id,qty"
    committed = [("1", "10"), ("1", "100"), ("2", "20"), ("3", "30"), ("20", "200"),
                 ("21", "210"), ("40", "400")]
    empty = "SELECT 0 AS id WHERE false"

    def function(name, source, actions, returning="t.id", result="int"):
        q(f"""CREATE FUNCTION by_source_{name}() RETURNS {result} LANGUAGE plpgsql AS $$
        DECLARE v {result}; BEGIN
          MERGE INTO by_source_parent t USING ({source}) s(id) ON t.id=s.id
          {actions} RETURNING {returning} INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")

    function("first", empty, "WHEN NOT MATCHED BY SOURCE THEN DELETE")
    function("child", empty, "WHEN NOT MATCHED BY SOURCE AND t.id>=20 THEN DELETE")
    q("""CREATE FUNCTION by_source_both() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE summary text; source_id int;
        BEGIN
          MERGE INTO by_source_parent t USING (VALUES (1),(2),(20),(21),(40)) s(id)
          ON t.id=s.id WHEN MATCHED THEN DO NOTHING
          WHEN NOT MATCHED BY SOURCE THEN UPDATE SET qty=t.qty+1
          RETURNING (SELECT merge_action() || ':' || v.qty::text || ':' || new.qty::text
                     FROM by_source_values v WHERE v.id=t.id),s.id
          INTO summary,source_id;
          RETURN summary || ':' || coalesce(source_id::text,'null');
        END $$""", "CREATE FUNCTION")
    function("two_matches", "VALUES (1)", "WHEN MATCHED THEN UPDATE SET qty=t.qty+1 "
             "WHEN NOT MATCHED BY SOURCE THEN DELETE")
    function("joined_only", "VALUES (1),(2),(20),(21),(40)",
             "WHEN MATCHED AND false THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.id=1 THEN DELETE")
    function("wait", empty, "WHEN NOT MATCHED BY SOURCE AND t.id=20 AND t.qty<100 THEN UPDATE SET qty=t.qty+4 "
             "WHEN NOT MATCHED BY SOURCE AND t.id=20 THEN UPDATE SET qty=t.qty+1", "t.qty")

    def stats(tables=("by_source_parent", "by_source_child", "by_source_last")):
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        by_name = {row[fields.index("relname")]: row for row in rows}
        return tuple(int(by_name[table][fields.index(column)])
                     for table in tables
                     for column in ("seq_tup_read", "idx_tup_fetch"))

    def counted(before, expected):
        actual = tuple(end - start for start, end in zip(before, stats()))
        assert actual == expected, (actual, expected)

    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT by_source_demand", "SAVEPOINT", b"T")
    errors = (("first", (2, 0, 0, 0, 0, 0)), ("child", (3, 0, 3, 0, 0, 0)),
              ("two_matches", (0, 1, 0, 1, 0, 0)))
    for name, scans in errors:
        before = stats() if not reference else None
        wire.query(f"SELECT by_source_{name}()", tag=None, state="P0003", ready=b"E")
        q("ROLLBACK TO SAVEPOINT by_source_demand", "ROLLBACK", b"T")
        if not reference:
            counted(before, scans)
        wire.query(query, rows=committed, tag="SELECT 7", ready=b"T")
    wire.query("SELECT by_source_joined_only()", rows=[(None,)], ready=b"T")
    before = stats(("by_source_values",)) if not reference else None
    wire.query("SELECT by_source_both()", rows=[("UPDATE:30:31:null",)], ready=b"T")
    if not reference:
        after = stats(("by_source_values",))
        assert (after[0] - before[0], after[1] - before[1]) == (0, 1), (before, after)
    wire.query("SELECT qty FROM ONLY by_source_parent WHERE id=3", rows=[("31",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    pid_rows = wire.client.simple_query(wire.sock, "SELECT pg_backend_pid()") if reference else None
    pid = int(wire.client.data_row_values(pid_rows)[0][0]) if pid_rows else None
    q("SET lock_timeout='8s'", "SET")
    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE ONLY by_source_child SET qty=80 WHERE id=20", "UPDATE 1", b"T")
    statement = "SELECT by_source_wait()"
    described = []
    if wire.extended:
        wire.sock.sendall(wire.parse(statement) + wire.bind() + wire.describe_portal() + wire.packet(b"H"))
        described = [wire.client.read_message(wire.sock) for _ in range(3)]
        assert [kind for kind, _ in described] == [b"1", b"2", b"T"], described
        packet = wire.execute() + wire.packet(b"S")
    else:
        packet = wire.packet(b"Q", statement.encode() + b"\0")
    wire.sock.sendall(packet)
    wait_for_merge_row_lock(runner, wire.client, peer.sock, wire.sock, "by_source_child", pid)
    peer.command("COMMIT", "COMMIT")
    wire.check(statement, described + wire.client.read_until_ready(wire.sock), rows=[("84",)])
    q("RESET lock_timeout", "RESET")
    peer.command("UPDATE ONLY by_source_child SET qty=200 WHERE id=20", "UPDATE 1")
    wire.query(query, rows=committed, tag="SELECT 7")
    return query, committed


def verify_merge_source_demand(wire, reference):
    q = wire.command
    q("CREATE TABLE merge_source_demand(id int PRIMARY KEY, qty bigint)", "CREATE TABLE")
    q("CREATE INDEX merge_source_demand_qty_idx ON merge_source_demand(qty)", "CREATE INDEX")
    q("INSERT INTO merge_source_demand VALUES (1,10),(2,20),(3,30),(4,40)", "INSERT 0 4")
    q("CREATE TABLE merge_source_writes(id int PRIMARY KEY)", "CREATE TABLE")
    for name in ("merge_source_input", "merge_source_action", "merge_source_effect"):
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")
    if reference:
        for name in ("enable_hashjoin", "enable_mergejoin", "enable_material"):
            q(f"SET {name}=off", "SET")

    def function(name, sql, args=""):
        q(f"""CREATE FUNCTION {name}({args}) RETURNS bigint LANGUAGE plpgsql AS $$
            DECLARE n bigint;
            BEGIN {sql} INTO n; RETURN n; END $$""", "CREATE FUNCTION")

    query = "SELECT id,qty FROM merge_source_demand ORDER BY id"
    committed = [("1", "10"), ("2", "20"), ("3", "30"), ("4", "40")]
    source = "SELECT i AS id,nextval('merge_source_input') AS n FROM generate_series(1,4) AS g(i)"
    merge = "MERGE INTO merge_source_demand t USING {source} s ON t.id=s.id"
    assignment = " THEN UPDATE SET qty=s.n+nextval('merge_source_action') RETURNING s.n"
    function("demand_merge_source_direct", merge.format(source=f"({source})") + " WHEN MATCHED" + assignment)
    function("demand_merge_source_cte", f"WITH incoming AS ({source}) " + merge.format(source="incoming") +
             " WHEN MATCHED AND s.id>1" + assignment)
    counters = "SELECT currval('merge_source_input'),currval('merge_source_action')"
    wire.query("SELECT demand_merge_source_direct()", tag=None, state="P0003")
    wire.query(counters, rows=[("2", "2")])
    wire.query("SELECT demand_merge_source_cte()", tag=None, state="P0003")
    wire.query(counters, rows=[("5", "4")])
    wire.query(query, tag="SELECT 4", rows=committed)

    calculation = """(SELECT i AS id, CASE WHEN i=bad THEN 10/(i-i) ELSE i END AS n
        FROM generate_series(1,4) AS g(i))"""
    function("demand_merge_source_error", merge.format(source=calculation) +
             " WHEN MATCHED THEN UPDATE SET qty=s.n RETURNING s.n", args="bad int")
    wire.query("SELECT demand_merge_source_error(3)", tag=None, state="P0003")
    wire.query("SELECT demand_merge_source_error(2)", tag=None, state="22012")

    function("demand_merge_source_duplicate", """MERGE INTO merge_source_demand t
        USING (VALUES (1),(1),(2)) s(id) ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=t.qty+1 RETURNING t.qty""")
    wire.query("SELECT demand_merge_source_duplicate()", tag=None, state="21000")

    function("demand_merge_writing_source", """WITH incoming AS (
          INSERT INTO merge_source_writes SELECT nextval('merge_source_effect') FROM generate_series(1,4) RETURNING id
        ) MERGE INTO merge_source_demand t USING incoming s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.qty""")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_merge_source", "SAVEPOINT", b"T")
    wire.query("SELECT demand_merge_writing_source()", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_merge_source", "ROLLBACK", b"T")
    wire.query("SELECT currval('merge_source_effect')", rows=[("4",)], ready=b"T")
    wire.query("SELECT id FROM merge_source_writes", tag="SELECT 0", rows=[], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    wire.query(query, tag="SELECT 4", rows=committed)

    q("CREATE TABLE merge_source_keyed(id int PRIMARY KEY, payload text, k bigint, part int)", "CREATE TABLE")
    q("INSERT INTO merge_source_keyed VALUES (1,'keep',-5000000000,1),(2,'NULL',-5000000000,2),"
      "(3,NULL,NULL,2),(4,'other',5000000000,2)", "INSERT 0 4")
    function("demand_merge_source_key", """MERGE INTO merge_source_keyed t
        USING (SELECT -5000000000::bigint AS k, 2 AS part) s ON t.k=s.k AND t.part=s.part
        WHEN MATCHED THEN UPDATE SET payload=NULL
        RETURNING CASE WHEN old.payload='NULL' AND new.payload IS NULL THEN t.id ELSE -1 END""")
    wire.query("SELECT demand_merge_source_key()", rows=[("2",)])
    wire.query("SELECT id,payload FROM merge_source_keyed ORDER BY id", tag="SELECT 4",
               rows=[("1", "keep"), ("2", None), ("3", None), ("4", "other")])

    function("demand_merge_source_one", """MERGE INTO merge_source_demand t
        USING (SELECT id,qty FROM merge_source_demand WHERE id=2) s ON t.id=s.id
        WHEN MATCHED THEN UPDATE SET qty=s.qty+5 RETURNING s.qty+t.qty""")
    if reference:
        for name in ("enable_hashjoin", "enable_mergejoin", "enable_material"):
            q(f"RESET {name}", "RESET")
    return query, committed


def verify_merge_table_demand(wire, reference, peer=None):
    q = wire.command
    q("CREATE TABLE merge_table_input(id int PRIMARY KEY, payload text, units int[])", "CREATE TABLE")
    q("INSERT INTO merge_table_input VALUES (1,NULL,ARRAY[10]),(2,'NULL',ARRAY[20,21]),"
      "(3,'third',ARRAY[30]),(4,'fourth',ARRAY[40])", "INSERT 0 4")
    q("CREATE TABLE merge_table_dest(id int PRIMARY KEY, payload text)", "CREATE TABLE")
    q("INSERT INTO merge_table_dest VALUES (1,'one'),(2,'two'),(3,'three'),(4,'four')", "INSERT 0 4")
    query = "SELECT id,payload FROM merge_table_dest ORDER BY id"
    committed = [("1", "one"), ("2", "two"), ("3", "three"), ("4", "four")]
    if reference:
        for name in ("enable_hashjoin", "enable_mergejoin", "enable_material"):
            q(f"SET {name}=off", "SET")

    q("""CREATE FUNCTION demand_merge_table(first_id int, last_id int) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE v text; source_units int[];
        BEGIN
          MERGE INTO merge_table_dest t USING merge_table_input s ON t.id=s.id
          WHEN MATCHED AND s.id>=first_id AND s.id<=last_id THEN UPDATE SET payload=s.payload
          WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.payload)
          RETURNING s.payload,s.units INTO v,source_units;
          RETURN v || ':' || source_units::text;
        END $$""", "CREATE FUNCTION")

    def source_reads():
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        return next(int(row[fields.index("seq_tup_read")]) for row in rows
                    if row[fields.index("relname")] == "merge_table_input")

    before = source_reads() if not reference else 0
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_merge_table", "SAVEPOINT", b"T")
    wire.query("SELECT demand_merge_table(2,4)", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_merge_table", "ROLLBACK", b"T")
    after_prefix = source_reads() if not reference else 0
    wire.query("SELECT demand_merge_table(2,2)", rows=[("NULL:{20,21}",)], ready=b"T")
    wire.query("SELECT payload FROM merge_table_dest WHERE id=2", rows=[("NULL",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    if not reference:
        assert (after_prefix - before, source_reads() - after_prefix) == (3, 4)
    wire.query(query, tag="SELECT 4", rows=committed)

    if peer:
        peer.command("BEGIN", "BEGIN", b"T")
        peer.command("UPDATE merge_table_input SET payload='uncommitted' WHERE id=2", "UPDATE 1", b"T")
        q("SET lock_timeout='2s'", "SET")
        q("BEGIN", "BEGIN", b"T")
        wire.query("SELECT demand_merge_table(2,2)", rows=[("NULL:{20,21}",)], ready=b"T")
        q("ROLLBACK", "ROLLBACK")
        q("RESET lock_timeout", "RESET")
        peer.command("ROLLBACK", "ROLLBACK")

    q("CREATE ROLE merge_table_reader", "CREATE ROLE")
    q("GRANT SELECT ON merge_table_input TO merge_table_reader", "GRANT")
    q("GRANT SELECT,INSERT,UPDATE ON merge_table_dest TO merge_table_reader", "GRANT")
    q("ALTER TABLE merge_table_input ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    q("CREATE POLICY merge_table_visible ON merge_table_input FOR SELECT TO merge_table_reader USING (id=2)",
      "CREATE POLICY")
    q("BEGIN", "BEGIN", b"T")
    q("SET ROLE merge_table_reader", "SET", b"T")
    wire.query("SELECT demand_merge_table(1,4)", rows=[("NULL:{20,21}",)], ready=b"T")
    q("RESET ROLE", "RESET", b"T")
    q("ROLLBACK", "ROLLBACK")

    q("""CREATE FUNCTION demand_merge_table_self() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE v text;
        BEGIN
          MERGE INTO merge_table_dest t USING merge_table_dest s ON t.id=s.id
          WHEN MATCHED AND s.id=2 THEN UPDATE SET id=t.id+10,payload=s.payload || ' changed'
          RETURNING s.payload || ':' || t.payload INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")
    if reference:
        for name in ("enable_hashjoin", "enable_mergejoin", "enable_material"):
            q(f"RESET {name}", "RESET")
    return query, committed


def verify_merge_join_demand(wire, reference, peer):
    q = wire.command
    q("CREATE TABLE merge_join_left(grp int PRIMARY KEY, label text)", "CREATE TABLE")
    q("INSERT INTO merge_join_left VALUES (1,'first'),(2,'second')", "INSERT 0 2")
    q("CREATE TABLE merge_join_right(ord int PRIMARY KEY, units int[])", "CREATE TABLE")
    q("INSERT INTO merge_join_right VALUES (1,NULL),(2,ARRAY[20,21]),(3,ARRAY[30]),(4,ARRAY[40])",
      "INSERT 0 4")
    q("CREATE TABLE merge_join_empty(ord int)", "CREATE TABLE")
    q("CREATE TABLE merge_join_dest(id int PRIMARY KEY, payload text)", "CREATE TABLE")
    q("INSERT INTO merge_join_dest VALUES (12,'twelve'),(13,'thirteen'),(22,'twenty-two'),(23,'twenty-three')",
      "INSERT 0 4")
    query = "SELECT id,payload FROM merge_join_dest ORDER BY id"
    committed = [("12", "twelve"), ("13", "thirteen"), ("22", "twenty-two"), ("23", "twenty-three")]
    q("""CREATE FUNCTION demand_merge_join(first_id int, last_id int) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE v text; source_units int[];
        BEGIN
          MERGE INTO merge_join_dest t USING merge_join_left a JOIN merge_join_right b ON b.ord>a.grp
          ON t.id=a.grp*10+b.ord
          WHEN MATCHED AND t.id>=first_id AND t.id<=last_id THEN UPDATE SET payload=a.label
          RETURNING a.label,b.units INTO v,source_units;
          RETURN v || ':' || source_units::text;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION demand_empty_merge_join() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE v text;
        BEGIN
          MERGE INTO merge_join_dest t USING merge_join_left a CROSS JOIN merge_join_empty b
          ON t.id=a.grp*10+b.ord
          WHEN NOT MATCHED BY SOURCE AND t.id=22 THEN UPDATE SET payload='no source'
          RETURNING t.payload || ':' || (a.label IS NULL)::text INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")

    def source_reads():
        rows, state, message, fields, _ = runner.decode_wire_result(
            wire.client.simple_query(wire.sock, "SELECT * FROM pg_stat_tables"))
        assert state is None, (state, message)
        counts = {row[fields.index("relname")]: int(row[fields.index("seq_tup_read")]) for row in rows}
        return counts["merge_join_left"], counts["merge_join_right"]

    before = source_reads() if not reference else None
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_merge_join", "SAVEPOINT", b"T")
    wire.query("SELECT demand_merge_join(12,13)", tag=None, state="P0003", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_merge_join", "ROLLBACK", b"T")
    wire.query(query, tag="SELECT 4", rows=committed, ready=b"T")
    after_prefix = source_reads() if not reference else None
    wire.query("SELECT demand_merge_join(23,23)", rows=[("second:{30}",)], ready=b"T")
    wire.query("SELECT demand_empty_merge_join()", rows=[("no source:true",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    if not reference:
        after = source_reads()
        assert tuple(right - left for left, right in zip(before, after_prefix)) == (1, 3), (before, after_prefix)
        assert tuple(right - left for left, right in zip(after_prefix, after)) == (3, 4), (after_prefix, after)
    wire.query(query, tag="SELECT 4", rows=committed)

    q("""CREATE FUNCTION demand_merge_three_sources() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE v text;
        BEGIN
          MERGE INTO merge_join_dest t
          USING merge_join_left a JOIN merge_join_right b ON b.ord>a.grp
            JOIN merge_join_right c ON c.ord=b.ord-1
          ON t.id=a.grp*10+b.ord
          WHEN MATCHED AND t.id=23 THEN UPDATE SET payload=a.label
          RETURNING a.label || ':' || b.units::text || ':' || c.units::text INTO v;
          RETURN v;
        END $$""", "CREATE FUNCTION")
    q("BEGIN", "BEGIN", b"T")
    wire.query("SELECT demand_merge_three_sources()", rows=[("second:{30}:{20,21}",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE merge_join_right SET units=ARRAY[99] WHERE ord=3", "UPDATE 1", b"T")
    q("SET lock_timeout='2s'", "SET")
    q("BEGIN", "BEGIN", b"T")
    wire.query("SELECT demand_merge_join(23,23)", rows=[("second:{30}",)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q("RESET lock_timeout", "RESET")
    peer.command("ROLLBACK", "ROLLBACK")

    q("CREATE ROLE merge_join_reader", "CREATE ROLE")
    q("GRANT SELECT ON merge_join_left, merge_join_right TO merge_join_reader", "GRANT")
    q("GRANT SELECT,UPDATE ON merge_join_dest TO merge_join_reader", "GRANT")
    q("ALTER TABLE merge_join_right ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    q("CREATE POLICY merge_join_visible ON merge_join_right FOR SELECT TO merge_join_reader USING (ord=2)",
      "CREATE POLICY")
    q("BEGIN", "BEGIN", b"T")
    q("SET ROLE merge_join_reader", "SET", b"T")
    wire.query("SELECT demand_merge_join(12,23)", rows=[("first:{20,21}",)], ready=b"T")
    q("RESET ROLE", "RESET", b"T")
    q("ROLLBACK", "ROLLBACK")
    q("ALTER TABLE merge_join_right DISABLE ROW LEVEL SECURITY", "ALTER TABLE")
    return query, committed


def verify_nested_trigger_read_demand(wire):
    q = wire.command
    q("CREATE TABLE nested_demand(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    q("INSERT INTO nested_demand VALUES (1,10),(2,20),(3,30)", "INSERT 0 3")
    sequences = ("nested_rows", "nested_statement", "nested_limit", "nested_assignment")
    for name in sequences:
        q(f"CREATE SEQUENCE {name}", "CREATE SEQUENCE")
        wire.query(f"SELECT nextval('{name}')", rows=[("1",)])
    counters = "SELECT " + ",".join(f"currval('{name}')" for name in sequences)

    q("""CREATE FUNCTION nested_read_row() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE n bigint;
        BEGIN
          PERFORM nextval('nested_rows') FROM generate_series(1,8);
          PERFORM nextval('nested_limit') FROM generate_series(1,8) LIMIT 2;
          SELECT nextval('nested_assignment') INTO n FROM generate_series(1,8);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION nested_read_statement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('nested_statement') FROM changed_rows CROSS JOIN generate_series(1,8);
          RETURN NULL;
        END $$""", "CREATE FUNCTION")
    for event, change, transition in (
        ("INSERT", "INSERT INTO nested_demand VALUES (4,40),(5,50),(6,60)", "NEW"),
        ("UPDATE", "UPDATE nested_demand SET qty=qty+10", "NEW"),
        ("DELETE", "DELETE FROM nested_demand", "OLD"),
    ):
        q(f"CREATE TRIGGER nested_{event.lower()}_row AFTER {event} ON nested_demand "
          "FOR EACH ROW EXECUTE FUNCTION nested_read_row()", "CREATE TRIGGER")
        q(f"CREATE TRIGGER nested_{event.lower()}_stmt AFTER {event} ON nested_demand "
          f"REFERENCING {transition} TABLE AS changed_rows FOR EACH STATEMENT "
          "EXECUTE FUNCTION nested_read_statement()", "CREATE TRIGGER")
        q(f"""CREATE FUNCTION nested_demand_{event.lower()}() RETURNS int LANGUAGE plpgsql AS $$
            DECLARE n int;
            BEGIN {change} RETURNING id INTO n; RETURN n; END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION nested_update_one() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int;
        BEGIN
          UPDATE nested_demand SET qty=qty+1 WHERE id=1 RETURNING id INTO STRICT n;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    q("UPDATE nested_demand SET qty=qty+1 WHERE id=1", "UPDATE 1")
    wire.query(counters, rows=[("9", "9", "3", "2")])
    wire.query("SELECT nested_update_one()", rows=[("1",)])
    wire.query(counters, rows=[("17", "17", "5", "3")])

    query = "SELECT id,qty FROM nested_demand ORDER BY id"
    committed = [("1", "12"), ("2", "20"), ("3", "30")]
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_nested_demand", "SAVEPOINT", b"T")
    for event, counts in (
        ("insert", ("33", "17", "9", "5")),
        ("update", ("49", "17", "13", "7")),
        ("delete", ("65", "17", "17", "9")),
    ):
        wire.query(f"SELECT nested_demand_{event}()", tag=None, state="P0003", ready=b"E")
        q("ROLLBACK TO SAVEPOINT before_nested_demand", "ROLLBACK", b"T")
        wire.query(counters, rows=[counts], ready=b"T")
        wire.query(query, rows=committed, tag="SELECT 3", ready=b"T")
    q("COMMIT", "COMMIT")
    return query, committed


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
        create_fixture(wire)
        verify_insert_returning_demand(wire)
        peer_address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(peer_address, timeout=runner.wire_timeout()) as peer_sock:
            if server:
                client.startup(peer_sock, "alice", "info")
            else:
                client.startup_reference(peer_sock, user, database, password)
            peer = Wire(client, peer_sock, wire.extended)
            update_query, original_updates = verify_update_returning_demand(wire, peer)
            delete_query, original_deletes = verify_delete_returning_demand(wire, peer)
            merge_demand_query, original_merges = verify_merge_returning_demand(wire, peer, reference)
            merge_table_query, merge_table_rows = verify_merge_table_demand(wire, reference, peer)
            merge_join_query, merge_join_rows = verify_merge_join_demand(wire, reference, peer)
            merge_target_query, merge_target_rows = verify_merge_target_demand(wire, reference, peer)
            merge_secondary_query, merge_secondary_rows = verify_merge_secondary_demand(wire, reference, peer)
            merge_heap_query, merge_heap_rows = verify_merge_heap_demand(wire, reference, peer)
            merge_inherited_query, merge_inherited_rows = verify_merge_inherited_demand(wire, reference, peer)
            merge_by_source_query, merge_by_source_rows = verify_merge_by_source_demand(wire, reference, peer)
        nested_query, nested_rows = verify_nested_trigger_read_demand(wire)
        merge_source_query, merge_source_rows = verify_merge_source_demand(wire, reference)
        query, rows, merged, merged_rows = verify(wire)
        wire.query("SELECT demand_insert_select(1)", rows=[("20",)], ready=b"T")
        wire.query("SELECT demand_update_once(2)", rows=[("41",)], ready=b"T")
        wire.query("SELECT demand_delete_single(2)", rows=[("2",)], ready=b"T")
        wire.query("SELECT id FROM delete_demand WHERE qty=20", tag="SELECT 0", rows=[], ready=b"T")
        wire.query("SELECT nested_update_one()", rows=[("1",)], ready=b"T")
        wire.query("SELECT demand_merge_one()", rows=[("21",)], ready=b"T")
        wire.query("SELECT currval('merge_statement')", rows=[("101",)], ready=b"T")
        wire.query("SELECT demand_merge_source_one()", rows=[("45",)], ready=b"T")
        wire.query("SELECT qty FROM merge_source_demand WHERE id=2", rows=[("25",)], ready=b"T")
        wire.query("SELECT demand_merge_table_self()", rows=[("two:two changed",)], ready=b"T")
        wire.query("SELECT id FROM merge_table_dest WHERE payload='two changed'", rows=[("12",)], ready=b"T")
        wire.query("SELECT demand_merge_join(23,23)", rows=[("second:{30}",)], ready=b"T")
        wire.query("SELECT payload FROM merge_join_dest WHERE id=23", rows=[("second",)], ready=b"T")
        wire.query("SELECT demand_target_rekey()", rows=[("five",)], ready=b"T")
        wire.query("SELECT qty FROM merge_target_demand WHERE id=1000", rows=[("50",)], ready=b"T")
        wire.query("SELECT demand_target_missing_insert()", rows=[("900",)], ready=b"T")
        wire.query("SELECT qty FROM merge_target_demand WHERE id=900", rows=[("100",)], ready=b"T")
        wire.query("SELECT demand_secondary_one()", rows=[("21:9000",)], ready=b"T")
        wire.query("SELECT qty FROM merge_secondary_demand WHERE id=2", rows=[("21",)], ready=b"T")
        wire.query("SELECT demand_heap_one()", rows=[("21",)], ready=b"T")
        wire.query("SELECT demand_inherited_one()", rows=[("110:111:222",)], ready=b"T")
        wire.query("SELECT qty FROM ONLY inherited_demand_a WHERE id=10", rows=[("111",)], ready=b"T")
        wire.query("SELECT by_source_both()", rows=[("UPDATE:30:31:null",)], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query(query, tag="SELECT 3", rows=rows)
        wire.query(merged, tag="SELECT 2", rows=merged_rows)
        wire.query("SELECT id,qty FROM returning_demand ORDER BY id", rows=[("1", "10")])
        wire.query(update_query, rows=original_updates, tag="SELECT 4")
        wire.query("SELECT id FROM update_demand WHERE qty=20", rows=[("2",)])
        wire.query(delete_query, rows=original_deletes, tag="SELECT 4")
        wire.query("SELECT id FROM delete_demand WHERE qty=20", rows=[("2",)])
        wire.query(nested_query, rows=nested_rows, tag="SELECT 3")
        wire.query(merge_demand_query, rows=original_merges, tag="SELECT 4")
        wire.query("SELECT id FROM merge_demand WHERE qty=20", rows=[("2",)])
        wire.query(merge_source_query, rows=merge_source_rows, tag="SELECT 4")
        wire.query("SELECT id FROM merge_source_demand WHERE qty=20", rows=[("2",)])
        wire.query(merge_table_query, rows=merge_table_rows, tag="SELECT 4")
        wire.query(merge_join_query, rows=merge_join_rows, tag="SELECT 4")
        wire.query(merge_target_query, rows=merge_target_rows, tag="SELECT 4")
        wire.query(merge_secondary_query, rows=merge_secondary_rows, tag="SELECT 5")
        wire.query(merge_heap_query, rows=merge_heap_rows, tag="SELECT 40")
        wire.query(merge_inherited_query, rows=merge_inherited_rows, tag="SELECT 8")
        wire.query(merge_by_source_query, rows=merge_by_source_rows, tag="SELECT 7")
        wire.query("SELECT merge_variable_values(10,NULL,4) AS v", rows=[("UPDATE:4",)], fields=[("v", 25)])
        wire.query("SELECT mutation_found_returning(1) AS v", rows=[("15",)], fields=[("v", 23)])
        print(f"PL/pgSQL mutation FOUND passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
