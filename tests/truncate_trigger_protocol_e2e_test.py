#!/usr/bin/env python3
"""Check TRUNCATE trigger groups, ordering, visibility and atomic rollback."""
from pathlib import Path
import select
import time

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def exercise(review, extended):
    wire = Wire(review.client, review.sock, extended)
    q = wire.command
    q("CREATE TABLE inventory(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE annex() INHERITS(inventory)", "CREATE TABLE")
    q("CREATE TABLE items(id int REFERENCES inventory(id))", "CREATE TABLE")
    q("CREATE TABLE boxes(id int)", "CREATE TABLE")
    q("CREATE VIEW stock AS SELECT id FROM inventory", "CREATE VIEW")
    q("CREATE TABLE audit(seq bigserial, rel text, tg text, phase text, op text, scope text, n int)", "CREATE TABLE")
    q("""CREATE FUNCTION record_clear() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE visible_count integer;
         BEGIN
           SELECT count(*) INTO visible_count FROM inventory;
           INSERT INTO audit(rel,tg,phase,op,scope,n)
             VALUES(TG_TABLE_NAME,TG_NAME,TG_WHEN,TG_OP,TG_LEVEL,visible_count);
           RETURN NULL;
         END $$""", "CREATE FUNCTION")
    for spec, state in (
        ("AFTER TRUNCATE ON inventory FOR ROW", "0A000"),
        ("BEFORE TRUNCATE ON inventory FOR EACH ROW", "0A000"),
        ("AFTER TRUNCATE ON stock", "42809"),
        ("INSTEAD OF TRUNCATE ON inventory FOR EACH ROW", "42809"),
        ("AFTER TRUNCATE ON inventory REFERENCING OLD TABLE AS prior", "0A000"),
    ):
        wire.query(f"CREATE TRIGGER invalid {spec} EXECUTE FUNCTION record_clear()", state=state, tag=None)

    for table in ("boxes", "inventory", "annex", "items"):
        for name, timing, clause in (("z_clear", "BEFORE", ""), ("a_clear", "BEFORE", "FOR STATEMENT"),
                                     ("done", "AFTER", "FOR EACH STATEMENT")):
            q(f"CREATE TRIGGER {name} {timing} TRUNCATE ON {table} {clause} EXECUTE FUNCTION record_clear()",
              "CREATE TRIGGER")
    q("CREATE TRIGGER skipped BEFORE TRUNCATE ON inventory WHEN (false) EXECUTE FUNCTION record_clear()",
      "CREATE TRIGGER")
    q("CREATE TRIGGER wrong_event BEFORE DELETE ON inventory FOR EACH STATEMENT EXECUTE FUNCTION record_clear()",
      "CREATE TRIGGER")
    q("INSERT INTO inventory VALUES(1)", "INSERT 0 1")
    q("INSERT INTO annex VALUES(2)", "INSERT 0 1")
    q("INSERT INTO items VALUES(1)", "INSERT 0 1")
    q("INSERT INTO boxes VALUES(9)", "INSERT 0 1")
    log = "SELECT rel,tg,phase,op,scope,n FROM audit ORDER BY seq"

    def events(tables, initial, final):
        return [(table, name, phase, "TRUNCATE", "STATEMENT", count)
                for phase, names, count in (("BEFORE", ("a_clear", "z_clear"), initial),
                                            ("AFTER", ("done",), final))
                for table in tables for name in names]

    def cascade(sql, ready):
        frames = wire.send_statements(sql)
        notices = [review.client.diagnostic_fields(body) for kind, body in frames if kind == b"N"]
        assert [(n[b"C"], n[b"M"]) for n in notices] == [
            (b"00000", b'truncate cascades to table "items"')
        ], (sql, notices)
        wire.check(sql, [frame for frame in frames if frame[0] != b"N"], tag="TRUNCATE TABLE", ready=ready)

    wire.query("TRUNCATE inventory", state="0A000", tag=None)
    wire.query(log, tag="SELECT 0")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT held", "SAVEPOINT", b"T")
    cascade("TRUNCATE ONLY inventory CASCADE", b"T")
    wire.query(log, tag="SELECT 6", rows=events(["inventory", "items"], "2", "1"), ready=b"T")
    q("ROLLBACK TO held", "ROLLBACK", b"T")
    wire.query(log, tag="SELECT 0", ready=b"T")
    wire.query("SELECT id FROM inventory ORDER BY id", tag="SELECT 2", rows=[("1",), ("2",)], ready=b"T")
    q("COMMIT", "COMMIT")

    cascade("TRUNCATE inventory, boxes, inventory CASCADE", b"I")
    expected = events(["inventory", "annex", "boxes", "items"], "2", "0")
    wire.query(log, rows=expected, tag="SELECT 12")
    q("TRUNCATE boxes", "TRUNCATE TABLE")
    expected += events(["boxes"], "0", "0")
    wire.query(log, rows=expected, tag="SELECT 15")

    q("""CREATE FUNCTION reject_clear() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'reject clear' USING ERRCODE='P0001'; END $$""", "CREATE FUNCTION")
    q("INSERT INTO boxes VALUES (12)", "INSERT 0 1")
    for timing in ("BEFORE", "AFTER"):
        q(f"CREATE TRIGGER zz_reject {timing} TRUNCATE ON boxes EXECUTE FUNCTION reject_clear()",
          "CREATE TRIGGER")
        wire.query("TRUNCATE boxes", state="P0001", tag=None)
        wire.query("SELECT id FROM boxes", rows=[("12",)])
        wire.query(log, rows=expected, tag="SELECT 15")
        q("DROP TRIGGER zz_reject ON boxes", "DROP TRIGGER")
    return expected


def identity_and_names(wire):
    q = wire.command
    q("CREATE SCHEMA packing", "CREATE SCHEMA")
    q("CREATE TABLE packing.batch(id serial PRIMARY KEY, units int)", "CREATE TABLE")
    q("CREATE TABLE restarts(s text, t text, rel text, n int)", "CREATE TABLE")
    q("INSERT INTO packing.batch(units) VALUES (5),(6)", "INSERT 0 2")
    q("""CREATE FUNCTION after_restart() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           INSERT INTO packing.batch(units) VALUES (7);
           INSERT INTO restarts SELECT TG_TABLE_SCHEMA,TG_TABLE_NAME,TG_RELNAME,id FROM packing.batch;
           RETURN NULL;
         END $$""", "CREATE FUNCTION")
    q("CREATE TRIGGER retired AFTER TRUNCATE ON packing.batch EXECUTE FUNCTION after_restart()",
      "CREATE TRIGGER")
    q("ALTER TABLE packing.batch DISABLE TRIGGER retired", "ALTER TABLE")
    q("TRUNCATE packing.batch", "TRUNCATE TABLE")
    wire.query("SELECT id FROM packing.batch", tag="SELECT 0")
    q("ALTER TABLE packing.batch ENABLE TRIGGER retired", "ALTER TABLE")
    q("TRUNCATE packing.batch CONTINUE IDENTITY", "TRUNCATE TABLE")
    wire.query("SELECT id FROM packing.batch", rows=[("3",)])
    q("TRUNCATE packing.batch RESTART IDENTITY", "TRUNCATE TABLE")
    wire.query("SELECT id FROM packing.batch", rows=[("1",)])
    wire.query("SELECT s,t,rel,n FROM restarts ORDER BY n", tag="SELECT 2",
               rows=[("packing", "batch", "batch", "1"), ("packing", "batch", "batch", "3")])


def nested_targets(wire):
    q = wire.command
    q("CREATE TABLE head(id int)", "CREATE TABLE")
    q("CREATE TABLE peer(id int)", "CREATE TABLE")
    q("""CREATE FUNCTION nested_reset() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN TRUNCATE peer; RETURN NULL; END $$""", "CREATE FUNCTION")
    for phase in ("BEFORE", "AFTER"):
        q("INSERT INTO head VALUES (1)", "INSERT 0 1")
        q("INSERT INTO peer VALUES (2)", "INSERT 0 1")
        q(f"CREATE TRIGGER nested {phase} TRUNCATE ON head EXECUTE FUNCTION nested_reset()", "CREATE TRIGGER")
        wire.query("TRUNCATE head,peer", state="55006", tag=None)
        wire.query("SELECT id FROM head", rows=[("1",)])
        wire.query("SELECT id FROM peer", rows=[("2",)])
        q("TRUNCATE head", "TRUNCATE TABLE")
        wire.query("SELECT id FROM head", tag="SELECT 0")
        wire.query("SELECT id FROM peer", tag="SELECT 0")
        q("DROP TRIGGER nested ON head", "DROP TRIGGER")


def cascade_order(wire, client):
    q = wire.command
    q("CREATE TABLE clears(i serial, t text)", "CREATE TABLE")
    q("""CREATE FUNCTION ordered_clear() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO clears(t) VALUES(TG_TABLE_NAME); RETURN NULL; END $$""", "CREATE FUNCTION")
    for table, columns in (
        ("west", "(id int PRIMARY KEY)"), ("east", "(id int PRIMARY KEY)"),
        ("third", "(id int PRIMARY KEY, k int REFERENCES east(id))"),
        ("zz", "(id int REFERENCES west(id))"), ("aa", "(id int REFERENCES west(id))"),
        ("fourth", "(id int REFERENCES third(id))"),
        ("zz_sub", "() INHERITS(west)"), ("aa_sub", "() INHERITS(west)"),
    ):
        q(f"CREATE TABLE {table}{columns}", "CREATE TABLE")
        q(f"CREATE TRIGGER audit_clear AFTER TRUNCATE ON {table} EXECUTE FUNCTION ordered_clear()",
          "CREATE TRIGGER")
    added = ["third", "zz", "aa", "fourth"]
    for targets, first in (("west,east", ["west", "zz_sub", "aa_sub", "east"]),
                           ("east,west", ["east", "west", "zz_sub", "aa_sub"])):
        sql = "TRUNCATE " + targets + " CASCADE"
        frames = wire.send_statements(sql)
        messages = [client.diagnostic_fields(b)[b"M"].decode() for k, b in frames if k == b"N"]
        assert messages == [f'truncate cascades to table "{t}"' for t in added], messages
        wire.check(sql, [f for f in frames if f[0] != b"N"], tag="TRUNCATE TABLE")
        wire.query("SELECT t FROM clears ORDER BY i", rows=[(t,) for t in first + added], tag="SELECT 8")
        q("TRUNCATE clears", "TRUNCATE TABLE")


def crash_during_trigger(review, wire):
    for table in ("reset_main", "reset_nested", "reset_log"):
        wire.command(f"CREATE TABLE {table}(id int PRIMARY KEY)", "CREATE TABLE")
        wire.command(f"INSERT INTO {table} VALUES(11)", "INSERT 0 1")
    wire.command("""CREATE FUNCTION interrupted_clear() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                      INSERT INTO reset_log VALUES(21);
                      TRUNCATE reset_nested;
                      FOR i IN 1..1000 LOOP INSERT INTO reset_log VALUES(i+100); END LOOP;
                      RETURN NULL;
                    END $$""", "CREATE FUNCTION")
    wire.command("CREATE TRIGGER second_clear AFTER TRUNCATE ON reset_main "
                 "FOR EACH STATEMENT EXECUTE FUNCTION interrupted_clear()", "CREATE TRIGGER")
    # The inner completion marker proves the outer AFTER trigger already
    # wrote to a third table. Kill before the enclosing command completes.
    root = Path(review.server["dir"]) / "info"
    marker = root / "reset_nested.truncate_state"
    assert not marker.exists()
    review.sock.sendall(wire.packet(b"Q", b"TRUNCATE reset_main\0"))
    deadline = time.monotonic() + 20
    while not marker.exists():
        if select.select([review.sock], [], [], 0.01)[0]:
            raise AssertionError(review.client.read_until_ready(review.sock))
        assert time.monotonic() < deadline, "nested TRUNCATE did not complete"
    assert (root / "reset_main.truncate_state").exists()
    assert not select.select([review.sock], [], [], 0)[0]
    for _ in range(2):
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
        current = Wire(review.client, review.sock, True)
        for table in ("reset_main", "reset_nested", "reset_log"):
            current.query(f"SELECT id FROM {table} ORDER BY id", rows=[("11",)])


def main():
    review = Review("TRUNCATE_TRIGGER")
    try:
        expected = exercise(review, False)
        if review.server is not None:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
        wire = Wire(review.client, review.sock, True)
        wire.query("SELECT id FROM boxes", rows=[("12",)])
        log = "SELECT rel,tg,phase,op,scope,n FROM audit ORDER BY seq"
        wire.query(log, rows=expected, tag="SELECT 15")
        wire.command("BEGIN", "BEGIN", b"T")
        wire.command("TRUNCATE boxes", "TRUNCATE TABLE", b"T")
        wire.query("SELECT count(*) FROM audit", rows=[("18",)], ready=b"T")
        if review.server is not None:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            wire = Wire(review.client, review.sock, True)
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query("SELECT id FROM boxes", rows=[("12",)])
        wire.query(log, rows=expected, tag="SELECT 15")
        if review.server is not None:
            path = Path(review.server["dir"]) / "info" / ".triggers"
            saved = path.read_bytes()
            try:
                path.write_bytes(saved[:-1])
                wire.query("TRUNCATE boxes", state="XX001", tag=None)
            finally:
                path.write_bytes(saved)
            wire.query("SELECT id FROM boxes", rows=[("12",)])
        identity_and_names(wire)
        nested_targets(wire)
        cascade_order(wire, review.client)
        if review.server is not None:
            crash_during_trigger(review, wire)
        print("TRUNCATE_TRIGGER_PROTOCOL_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
