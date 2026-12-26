#!/usr/bin/env python3
"""Check FK match modes on the wire, including deferred events and restarts."""
from compat.numeric_type_review import Review
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from incoming_foreign_key_lock_protocol_e2e_test import peer_socket, wait_then
from integer_parameter_cast_index_protocol_e2e_test import assert_probe, scan_counts
from session_setting_functions_protocol_e2e_test import Wire, runner


def reject(w, sql, state="23503", ready=b"I"):
    w.query(sql, tag=None, state=state, ready=ready)


def describe_modes(w):
    sql = ("SELECT conname,confmatchtype,connoinherit,pg_get_constraintdef(oid) AS def FROM pg_catalog.pg_constraint "
           "WHERE conname IN ('pair_pk','both_fk','some_fk','pending_fk') ORDER BY conname")
    base = "FOREIGN KEY (x, y) REFERENCES pairs(a, b)"
    w.query(sql, tag="SELECT 4", fields=[("conname", 19), ("confmatchtype", 18), ("connoinherit", 16), ("def", 25)],
            rows=[("both_fk", "f", "t", base + " MATCH FULL ON UPDATE CASCADE ON DELETE SET NULL (y)"),
                  ("pair_pk", " ", "t", "PRIMARY KEY (a, b)"),
                  ("pending_fk", "f", "t", base + " MATCH FULL DEFERRABLE INITIALLY DEFERRED"),
                  ("some_fk", "s", "t", base)])
    sql = ("SELECT confmatchtype,connoinherit,conperiod FROM pg_catalog.pg_constraint "
           "WHERE conname IN ('both_fk','pair_pk','some_fk') ORDER BY conname")
    frames = w.exchange(w.parse(sql) + w.bind(result_format=1) + w.describe_portal() + w.execute() + w.packet(b"S"))
    assert b"".join(kind for kind, _ in frames) == b"12TDDDCZ", frames
    assert w.client.row_description_fields(frames) == [
        (b"confmatchtype", 2606, 16, 18, 1, -1, 1),
        (b"connoinherit", 2606, 19, 16, 1, -1, 1),
        (b"conperiod", 2606, 20, 16, 1, -1, 1)], frames
    assert w.client.data_row_values(frames) == [[mode, b"\x01", b"\x00"] for mode in (b"f", b" ", b"s")], frames


def definitions(w):
    w.command("CREATE TABLE pairs(a int,b int,CONSTRAINT pair_pk PRIMARY KEY(a,b))", "CREATE TABLE")
    target = "FOREIGN KEY(x,y) REFERENCES pairs(a,b) "
    create = "CREATE TABLE invalid_match(x int,y int," + target
    for spec in ("MATCH", "MATCH unknown", "MATCH FULL MATCH SIMPLE", "ON DELETE CASCADE MATCH FULL"):
        reject(w, create + spec + ")", "42601")
    reject(w, create + "MATCH PARTIAL)", "0A000")
    w.command("CREATE TABLE strict_pair(id int PRIMARY KEY,x int,y int,CONSTRAINT both_fk " + target +
              "MATCH FULL ON DELETE SET NULL (y) ON UPDATE CASCADE)", "CREATE TABLE")
    w.command("CREATE TABLE optional_pair(x int,y int,CONSTRAINT some_fk " + target + "MATCH SIMPLE)", "CREATE TABLE")
    w.command("CREATE TABLE pending(id int PRIMARY KEY,x int,y int,CONSTRAINT pending_fk " + target +
              "MATCH FULL DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    describe_modes(w)
    w.command("CREATE TABLE ip(k int PRIMARY KEY)", "CREATE TABLE")
    reject(w, "CREATE TABLE bad_inline(v int REFERENCES ip MATCH PARTIAL)", "0A000")
    w.command("CREATE TABLE inline_fk(v int REFERENCES ip MATCH FULL)", "CREATE TABLE")
    w.query("SELECT pg_get_constraintdef(oid) AS def FROM pg_constraint WHERE conname='inline_fk_v_fkey'",
            rows=[("FOREIGN KEY (v) REFERENCES ip(k) MATCH FULL",)])
    w.command("INSERT INTO inline_fk VALUES(NULL)", "INSERT 0 1")
    reject(w, "INSERT INTO inline_fk VALUES(1)")


def constraint_properties(w):
    prefix = "CREATE TABLE properties(x int,y int,CONSTRAINT props_fk FOREIGN KEY(x,y) REFERENCES pairs MATCH FULL "
    for options in ("INITIALLY DEFERRED NOT DEFERRABLE", "NOT DEFERRABLE INITIALLY DEFERRED",
                    "DEFERRABLE NOT DEFERRABLE", "INITIALLY DEFERRED INITIALLY IMMEDIATE",
                    "DEFERRABLE ON DELETE CASCADE"):
        reject(w, prefix + options + ")", "42601")
    reject(w, "CREATE TABLE properties(x int REFERENCES ip MATCH FULL DEFERRABLE DEFERRABLE)", "42601")
    reject(w, "CREATE TABLE properties(x int REFERENCES ip MATCH FULL NOT VALID)", "42601")
    w.command(prefix + "INITIALLY DEFERRED DEFERRABLE DEFERRABLE NOT VALID)", "CREATE TABLE")
    status = ("SELECT convalidated,condeferrable,condeferred FROM pg_constraint WHERE conname='props_fk'")
    w.query(status, rows=[("t", "t", "t")])
    w.command("ALTER TABLE properties DROP CONSTRAINT props_fk", "ALTER TABLE")
    alter = "ALTER TABLE properties ADD CONSTRAINT props_fk FOREIGN KEY(x,y) REFERENCES pairs MATCH FULL "
    reject(w, alter + "NOT VALID ON DELETE SET NULL", "42601")
    reject(w, alter + "NOT DEFERRABLE INITIALLY DEFERRED", "42601")
    w.command(alter + "INITIALLY DEFERRED NOT VALID", "ALTER TABLE")
    w.query(status, rows=[("f", "t", "t")])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO properties VALUES(NULL,1)", "INSERT 0 1", b"T")
    reject(w, "COMMIT")


def child_rows(w, ready=b"I"):
    w.query("SELECT id,x,y FROM strict_pair ORDER BY id", tag="SELECT 3", ready=ready,
            rows=[("1", "1", "4"), ("2", None, None), ("3", "2", "2")])


def immediate(w):
    w.command("INSERT INTO pairs VALUES(1,2),(2,2),(3,2),(4,2)", "INSERT 0 4")
    w.command("INSERT INTO optional_pair VALUES(NULL,2),(1,NULL),(NULL,NULL)", "INSERT 0 3")
    reject(w, "INSERT INTO optional_pair VALUES(1,1)")
    for values in ("(1,NULL,2)", "(1,1,NULL)", "(1,1,1)", "(1,1,2),(2,2,NULL)"):
        reject(w, "INSERT INTO strict_pair VALUES" + values)
    w.command("INSERT INTO strict_pair VALUES(1,1,2),(2,NULL,NULL),(3,2,2)", "INSERT 0 3")
    reject(w, "UPDATE strict_pair SET x=1 WHERE id=2")
    reject(w, "UPDATE strict_pair SET y=NULL WHERE id=1")
    w.command("INSERT INTO strict_pair VALUES(1,1,NULL) ON CONFLICT(id) DO NOTHING", "INSERT 0 0")
    reject(w, "INSERT INTO strict_pair VALUES(1,1,NULL) ON CONFLICT(id) DO UPDATE SET y=excluded.y")
    reject(w, "DELETE FROM pairs WHERE a=1")
    w.command("UPDATE pairs SET b=4 WHERE a=1", "UPDATE 1")
    child_rows(w)
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SAVEPOINT before_partial", "SAVEPOINT", b"T")
    reject(w, "UPDATE strict_pair SET x=NULL WHERE id=3", ready=b"E")
    w.command("ROLLBACK TO before_partial", "ROLLBACK", b"T")
    child_rows(w, b"T")
    w.command("ROLLBACK", "ROLLBACK")


def copy_input(w):
    sql = "COPY strict_pair(id,x,y) FROM STDIN"
    begin_copy(w.client, w.sock, sql)
    w.sock.sendall(w.packet(b"d", b"5\t1\t4\n6\t\\N\t2\n") + w.packet(b"c"))
    w.check(sql, finish_simple_copy(w.client, w.sock), state="23503", tag=None)
    child_rows(w)
    begin_copy(w.client, w.sock, sql)
    w.sock.sendall(w.packet(b"d", b"5\t1\t4\n6\t\\N\t\\N\n") + w.packet(b"c"))
    w.check(sql, finish_simple_copy(w.client, w.sock), tag="COPY 2")
    w.query("SELECT id,x,y FROM strict_pair WHERE id>=5 ORDER BY id", rows=[("5", "1", "4"), ("6", None, None)],
            tag="SELECT 2")
    w.command("DELETE FROM strict_pair WHERE id>=5", "DELETE 2")


def validate_history(w):
    w.command("CREATE TABLE history(id int PRIMARY KEY,x int,y int,note int)", "CREATE TABLE")
    w.command("INSERT INTO history VALUES(1,NULL,2,0),(2,NULL,NULL,1),(3,2,2,2)", "INSERT 0 3")
    alter = "ALTER TABLE history ADD CONSTRAINT history_fk FOREIGN KEY(x,y) REFERENCES pairs "
    reject(w, alter + "MATCH PARTIAL", "0A000")
    reject(w, alter + "MATCH FULL MATCH SIMPLE", "42601")
    reject(w, alter + "MATCH FULL")
    w.command(alter + "MATCH FULL NOT VALID", "ALTER TABLE")
    sql = "SELECT convalidated,pg_get_constraintdef(oid) AS def FROM pg_constraint WHERE conname='history_fk'"
    definition = "FOREIGN KEY (x, y) REFERENCES pairs(a, b) MATCH FULL"
    w.query(sql, rows=[("f", definition + " NOT VALID")])
    reject(w, "ALTER TABLE history VALIDATE CONSTRAINT history_fk")
    reject(w, "INSERT INTO history VALUES(4,2,NULL,0)")
    reject(w, "UPDATE history SET note=42 WHERE id=1")
    w.command("UPDATE history SET x=2 WHERE id=1", "UPDATE 1")
    w.command("ALTER TABLE history VALIDATE CONSTRAINT history_fk", "ALTER TABLE")
    w.query(sql, rows=[("t", definition)])
    w.command("ALTER TABLE history RENAME COLUMN y TO code", "ALTER TABLE")
    reject(w, "UPDATE history SET code=NULL WHERE id=1")
    w.query("SELECT x,code,note FROM history WHERE id=1", rows=[("2", "2", "0")])


def deferred(w):
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO pending VALUES(1,NULL,2),(2,3,NULL),(3,4,NULL)", "INSERT 0 3", b"T")
    w.command("SAVEPOINT partial", "SAVEPOINT", b"T")
    reject(w, "SET CONSTRAINTS pending_fk IMMEDIATE", ready=b"E")
    w.command("ROLLBACK TO partial", "ROLLBACK", b"T")
    w.command("UPDATE pending SET x=3 WHERE id=1", "UPDATE 1", b"T")
    w.command("UPDATE pending SET x=NULL WHERE id=2", "UPDATE 1", b"T")
    w.command("DELETE FROM pending WHERE id=3", "DELETE 1", b"T")
    w.command("SET CONSTRAINTS pending_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("COMMIT", "COMMIT")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("UPDATE pending SET x=NULL WHERE id=1", "UPDATE 1", b"T")
    reject(w, "COMMIT")
    w.query("SELECT id,x,y FROM pending ORDER BY id", rows=[("1", "3", "2"), ("2", None, None)], tag="SELECT 2")


def nullable_parent(w):
    w.command("CREATE TABLE nullable_parent(a int,b int,UNIQUE(a,b))", "CREATE TABLE")
    w.command("CREATE TABLE nullable_child(x int,y int,FOREIGN KEY(x,y) REFERENCES nullable_parent(a,b) "
              "MATCH FULL ON UPDATE CASCADE)", "CREATE TABLE")
    w.command("INSERT INTO nullable_parent VALUES(1,2)", "INSERT 0 1")
    w.command("INSERT INTO nullable_child VALUES(1,2)", "INSERT 0 1")
    reject(w, "UPDATE nullable_parent SET a=NULL")
    w.query("SELECT a,b FROM nullable_parent", rows=[("1", "2")])
    w.command("UPDATE nullable_parent SET a=NULL,b=NULL", "UPDATE 1")
    w.query("SELECT x,y FROM nullable_child", rows=[(None, None)])


def partial_action(w):
    w.command("CREATE TABLE repair(x int,y int,FOREIGN KEY(x,y) REFERENCES pairs MATCH FULL "
              "ON DELETE SET NULL(y) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("INSERT INTO pairs VALUES(7,2)", "INSERT 0 1")
    w.command("INSERT INTO repair VALUES(7,2)", "INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM pairs WHERE a=7", "DELETE 1", b"T")
    w.query("SELECT x,y FROM repair", rows=[("7", None)], ready=b"T")
    reject(w, "COMMIT")
    w.query("SELECT x,y FROM repair", rows=[("7", "2")])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM pairs WHERE a=7", "DELETE 1", b"T")
    w.command("UPDATE repair SET x=NULL", "UPDATE 1", b"T")
    w.command("COMMIT", "COMMIT")
    w.query("SELECT x,y FROM repair", rows=[(None, None)])


def self_and_text(w):
    w.command("CREATE TABLE folder(t int,id int,p int,q int,PRIMARY KEY(t,id),"
              "FOREIGN KEY(p,q) REFERENCES folder(t,id) MATCH FULL ON DELETE SET NULL)", "CREATE TABLE")
    w.command("INSERT INTO folder VALUES(1,1,1,2),(1,2,NULL,NULL)", "INSERT 0 2")
    reject(w, "INSERT INTO folder VALUES(2,1,1,NULL)")
    w.command("DELETE FROM folder WHERE t=1 AND id=2", "DELETE 1")
    w.query("SELECT t,id,p,q FROM folder", rows=[("1", "1", None, None)])
    w.command("CREATE TABLE text_parent(s text,n int,PRIMARY KEY(s,n))", "CREATE TABLE")
    w.command("CREATE TABLE text_child(s text,n int,FOREIGN KEY(s,n) REFERENCES text_parent MATCH FULL)",
              "CREATE TABLE")
    w.command("INSERT INTO text_parent VALUES('',1)", "INSERT 0 1")
    w.command("INSERT INTO text_child VALUES('',1),(NULL,NULL)", "INSERT 0 2")
    reject(w, "INSERT INTO text_child VALUES('',NULL)")
    w.query("SELECT s,n FROM text_child ORDER BY n", rows=[("", "1"), (None, None)], tag="SELECT 2")


def concurrent(w, peer):
    w.command("CREATE TABLE reversed_pair(first_col int,second_col int, FOREIGN KEY(first_col,second_col) "
              "REFERENCES pairs(b,a) MATCH FULL ON DELETE SET NULL)", "CREATE TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO reversed_pair VALUES(2,4)", "INSERT 0 1", b"T")
    peer.command("SET lock_timeout='5s'", "SET")
    wait_then(w, peer, "DELETE FROM pairs WHERE a=4", "COMMIT", tag="DELETE 1")
    w.query("SELECT first_col,second_col FROM reversed_pair", rows=[(None, None)])
    reject(w, "INSERT INTO reversed_pair VALUES(2,4)")


def parent_lookup(w, local):
    w.command("CREATE TABLE target(k int PRIMARY KEY, u bigint UNIQUE, a smallint, b bigint, "
              "UNIQUE(a,b))", "CREATE TABLE")
    w.command("CREATE INDEX reverse_target ON target(b,a)", "CREATE INDEX")
    w.command("INSERT INTO target VALUES(1,NULL,NULL,0),(2,-5,-1,7),(3,9,1,7)", "INSERT 0 3")
    w.command("CREATE TABLE source_fk(id int PRIMARY KEY, t int REFERENCES target(k), "
              "u bigint REFERENCES target(u), x bigint, y smallint, "
              "CONSTRAINT pair_ref FOREIGN KEY(x,y) REFERENCES target(b,a) DEFERRABLE)", "CREATE TABLE")

    def hit(sql, tag):
        before = scan_counts(w, "target") if local else None
        w.command(sql, tag)
        if local:
            assert_probe(w, "target", before, True, sql)

    reject(w, "INSERT INTO source_fk(id,u) VALUES(1,0)")
    reject(w, "INSERT INTO source_fk(id,x,y) VALUES(1,0,0)")
    hit("INSERT INTO source_fk(id,x,y) VALUES(1,7,-1)", "INSERT 0 1")
    hit("UPDATE source_fk SET t=3 WHERE id=1", "UPDATE 1")
    hit("UPDATE source_fk SET y=1 WHERE id=1", "UPDATE 1")
    w.command("CREATE INDEX by_u ON target(u)", "CREATE INDEX")
    hit("UPDATE source_fk SET u=-5 WHERE id=1", "UPDATE 1")
    reject(w, "UPDATE source_fk SET u=0 WHERE id=1")
    reject(w, "UPDATE source_fk SET t=-1 WHERE id=1")
    reject(w, "UPDATE source_fk SET y=2 WHERE id=1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS pair_ref DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("UPDATE source_fk SET y=2 WHERE id=1", "UPDATE 1", b"T")
    w.command("INSERT INTO target VALUES(4,0,2,7)", "INSERT 0 1", b"T")
    w.command("SET CONSTRAINTS pair_ref IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("COMMIT", "COMMIT")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS pair_ref DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("UPDATE source_fk SET x=8 WHERE id=1", "UPDATE 1", b"T")
    reject(w, "COMMIT")
    check_target(w)


def check_target(w):
    w.query("SELECT t,u,x,y FROM source_fk WHERE id=1", rows=[("3", "-5", "7", "2")],
            fields=[("t", 23), ("u", 20), ("x", 20), ("y", 21)])
    reject(w, "INSERT INTO source_fk(id,x,y) VALUES(3,7,4)")


def wait_for_parent(w, peer):
    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("UPDATE target SET b=8 WHERE k=2", "UPDATE 1", b"T")
    wait_then(w, peer, "INSERT INTO source_fk(id,x,y) VALUES(2,7,-1)", "ROLLBACK", tag="INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM target WHERE k=1", "DELETE 1", b"T")
    wait_then(w, peer, "UPDATE source_fk SET t=1 WHERE id=2", "COMMIT", state="23503")
    w.query("SELECT t,x,y FROM source_fk WHERE id=2", rows=[(None, "7", "-1")])


def named_modes(w):
    # Names are not unique within a schema. A non-deferrable sibling must
    # reject the entire named request, even when the first match can defer.
    w.command("CREATE TABLE mode_parent(k integer PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE mode_a(k integer CONSTRAINT shared_fk REFERENCES mode_parent "
              "DEFERRABLE)", "CREATE TABLE")
    w.command("CREATE TABLE mode_b(k integer CONSTRAINT shared_fk REFERENCES mode_parent)",
              "CREATE TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS shared_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    reject(w, "SET CONSTRAINTS shared_fk DEFERRED", "42809", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("DROP TABLE mode_b", "DROP TABLE")
    w.command("CREATE TABLE mode_b(k integer CONSTRAINT shared_fk REFERENCES mode_parent "
              "DEFERRABLE)", "CREATE TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    reject(w, "SET CONSTRAINTS shared_fk,absent_fk DEFERRED", "42704", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS shared_fk DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("INSERT INTO mode_a VALUES(1)", "INSERT 0 1", b"T")
    w.command("INSERT INTO mode_b VALUES(2)", "INSERT 0 1", b"T")
    w.command("INSERT INTO mode_parent VALUES(1)", "INSERT 0 1", b"T")
    reject(w, "SET CONSTRAINTS shared_fk IMMEDIATE", "23503", b"E")
    w.command("ROLLBACK", "ROLLBACK")

    # Only the first matching namespace is selected. Changing search_path
    # does not change the owners of an already deferred check.
    w.command("CREATE SCHEMA mode_ns", "CREATE SCHEMA")
    w.command("CREATE TABLE mode_ns.mode_c(k integer CONSTRAINT shared_fk REFERENCES "
              "public.mode_parent DEFERRABLE)", "CREATE TABLE")
    w.command("SET search_path=mode_ns,public", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS shared_fk DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("INSERT INTO mode_c VALUES(3)", "INSERT 0 1", b"T")
    w.command("SET search_path=public", "SET", b"T")
    w.command("SET CONSTRAINTS shared_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    reject(w, "SET CONSTRAINTS mode_ns.shared_fk IMMEDIATE", "23503", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("SET search_path=public", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS mode_ns.shared_fk DEFERRED", "SET CONSTRAINTS", b"T")
    reject(w, "INSERT INTO mode_b VALUES(4)", "23503", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("DROP TABLE mode_ns.mode_c", "DROP TABLE")
    w.command("DROP SCHEMA mode_ns", "DROP SCHEMA")
    w.command("DROP TABLE mode_a", "DROP TABLE")
    w.command("DROP TABLE mode_b", "DROP TABLE")
    w.command("DROP TABLE mode_parent", "DROP TABLE")


def constraint_snapshot(w):
    w.command("CREATE TABLE snapshot_p(k integer PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE snapshot_c(k integer CONSTRAINT before_fk REFERENCES snapshot_p "
              "DEFERRABLE)", "CREATE TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS before_fk DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("SET CONSTRAINTS before_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("SAVEPOINT old_name", "SAVEPOINT", b"T")
    w.command("ALTER TABLE snapshot_c RENAME CONSTRAINT before_fk TO after_fk", "ALTER TABLE", b"T")
    w.command("SET CONSTRAINTS after_fk DEFERRED", "SET CONSTRAINTS", b"T")
    reject(w, "SET CONSTRAINTS before_fk IMMEDIATE", "42704", b"E")
    w.command("ROLLBACK TO old_name", "ROLLBACK", b"T")
    w.command("SET CONSTRAINTS before_fk DEFERRED", "SET CONSTRAINTS", b"T")
    w.command("INSERT INTO snapshot_c VALUES(7)", "INSERT 0 1", b"T")
    w.command("SAVEPOINT pending_fk", "SAVEPOINT", b"T")
    reject(w, "SET CONSTRAINTS before_fk IMMEDIATE", "23503", b"E")
    w.command("ROLLBACK TO pending_fk", "ROLLBACK", b"T")
    w.command("INSERT INTO snapshot_p VALUES(7)", "INSERT 0 1", b"T")
    w.command("SET CONSTRAINTS before_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("COMMIT", "COMMIT")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS before_fk IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("ALTER TABLE snapshot_c ALTER CONSTRAINT before_fk NOT DEFERRABLE", "ALTER TABLE", b"T")
    reject(w, "SET CONSTRAINTS before_fk DEFERRED", "42809", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("DROP TABLE snapshot_c", "DROP TABLE")
    w.command("DROP TABLE snapshot_p", "DROP TABLE")


def primary_key_encodings(w):
    # Inline and table-level single-column keys use different separators.
    # Verify both the empty key and distinct strings with a long common prefix.
    for definition in ("k text PRIMARY KEY", "k text, PRIMARY KEY(k)"):
        w.command(f"CREATE TABLE enc_p({definition})", "CREATE TABLE")
        w.command("CREATE TABLE enc_c(k text REFERENCES enc_p(k))", "CREATE TABLE")
        prefix = "p" * 300
        w.command(f"INSERT INTO enc_p VALUES(''),('{prefix}a'),('{prefix}b')", "INSERT 0 3")
        w.command(f"INSERT INTO enc_c VALUES(''),('{prefix}b')", "INSERT 0 2")
        reject(w, f"INSERT INTO enc_c VALUES('{prefix}z')")
        reject(w, "DELETE FROM enc_p WHERE k=''")
        w.command("DELETE FROM enc_c WHERE k=''", "DELETE 1")
        w.command("DELETE FROM enc_p WHERE k=''", "DELETE 1")
        reject(w, "INSERT INTO enc_c VALUES('')")
        w.command("DROP TABLE enc_c", "DROP TABLE")
        w.command("DROP TABLE enc_p", "DROP TABLE")


def named_unique(w):
    w.command("CREATE SCHEMA key_names", "CREATE SCHEMA")
    w.command("CREATE TABLE key_names.products(sku int CONSTRAINT sku_code UNIQUE, "
              "region int, store int, v int, UNIQUE(region,store))", "CREATE TABLE")
    w.command("ALTER TABLE key_names.products ADD UNIQUE(store,v)", "ALTER TABLE")
    w.command("INSERT INTO key_names.products VALUES(1,2,3,4)", "INSERT 0 1")
    w.command("CREATE TABLE key_names.orders(item int REFERENCES key_names.products(sku))",
              "CREATE TABLE")
    w.command("INSERT INTO key_names.orders VALUES(1)", "INSERT 0 1")
    reject(w, "INSERT INTO key_names.orders VALUES(2)")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS key_names.sku_code, key_names.products_region_store_key, "
              "key_names.products_store_v_key IMMEDIATE", "SET CONSTRAINTS", b"T")
    reject(w, "SET CONSTRAINTS key_names.products_sku_key IMMEDIATE", "42704", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("BEGIN", "BEGIN", b"T")
    reject(w, "SET CONSTRAINTS key_names.sku_code DEFERRED", "42809", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("ALTER TABLE key_names.products RENAME CONSTRAINT sku_code TO sku_renamed", "ALTER TABLE")


def check_unique_names(w):
    reject(w, "DELETE FROM key_names.products WHERE sku=1")
    w.command("DROP TABLE key_names.orders", "DROP TABLE")
    for values in ("1,5,6,7", "9,2,3,8", "8,9,3,4"):
        reject(w, f"INSERT INTO key_names.products VALUES({values})", "23505")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET CONSTRAINTS key_names.sku_renamed IMMEDIATE", "SET CONSTRAINTS", b"T")
    reject(w, "SET CONSTRAINTS key_names.sku_code IMMEDIATE", "42704", b"E")
    w.command("ROLLBACK", "ROLLBACK")
    for name, values in (("sku_renamed", "1,5,6,7"), ("products_region_store_key", "9,2,3,8"),
                         ("products_store_v_key", "8,9,3,4")):
        w.command(f"ALTER TABLE key_names.products DROP CONSTRAINT {name}", "ALTER TABLE")
        w.command(f"INSERT INTO key_names.products VALUES({values})", "INSERT 0 1")
    w.command("DROP TABLE key_names.products", "DROP TABLE")
    w.command("DROP SCHEMA key_names", "DROP SCHEMA")


def main():
    review = Review("foreign_key_match")
    try:
        w = Wire(review.client, review.sock)
        named_modes(w)
        constraint_snapshot(w)
        primary_key_encodings(w)
        definitions(w)
        constraint_properties(w)
        immediate(w)
        copy_input(w)
        validate_history(Wire(review.client, review.sock, extended=True))
        deferred(w)
        nullable_parent(w)
        partial_action(w)
        self_and_text(w)
        parent_lookup(w, bool(review.server))
        with peer_socket(review) as sock:
            concurrent(w, Wire(review.client, sock))
            wait_for_parent(w, Wire(review.client, sock))
        named_unique(w)
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        check_unique_names(w)
        describe_modes(w)
        check_target(w)
        child_rows(w)
        reject(w, "DELETE FROM pairs WHERE a=1")
        reject(w, "INSERT INTO history VALUES(5,NULL,2,0)")
        w.command("BEGIN", "BEGIN", b"T")
        w.command("UPDATE pending SET y=NULL WHERE id=1", "UPDATE 1", b"T")
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        else:
            w.command("ROLLBACK", "ROLLBACK")
        w.query("SELECT x,y FROM pending WHERE id=1", rows=[("3", "2")])
        reject(w, "INSERT INTO strict_pair VALUES(4,NULL,2)")
    finally:
        review.close()


if __name__ == "__main__":
    main()
