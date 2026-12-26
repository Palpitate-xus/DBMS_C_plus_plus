#!/usr/bin/env python3
"""Exercise SET DEFAULT through the wire protocol and after abrupt restarts."""
import struct
from pathlib import Path

from compat.numeric_type_review import Review
from incoming_foreign_key_lock_protocol_e2e_test import peer_socket, wait_then
from session_setting_functions_protocol_e2e_test import Wire, runner


def catalog(w):
    w.query("SELECT conname,confupdtype,confdeltype,pg_get_constraintdef(oid) AS def "
            "FROM pg_constraint WHERE conname='c_f'",
            rows=[("c_f", "d", "d", "FOREIGN KEY (v) REFERENCES p(k) ON UPDATE SET DEFAULT ON DELETE SET DEFAULT")],
            fields=[("conname", 19), ("confupdtype", 18), ("confdeltype", 18), ("def", 25)])


def check_child(w, values, ready=b"I"):
    w.query("SELECT id,v FROM c ORDER BY id",
            rows=[(str(i), None if v is None else str(v)) for i, v in enumerate(values, 1)],
            tag=f"SELECT {len(values)}", fields=[("id", 23), ("v", 23)], ready=ready)


def rejected(w, statement, state="23503", ready=b"I"):
    w.query(statement, state=state, tag=None, ready=ready)


def replacements(w):
    w.command("CREATE TABLE p(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE c(id int PRIMARY KEY, v int DEFAULT 10 CONSTRAINT c_f REFERENCES p(k) "
              "ON UPDATE SET DEFAULT ON DELETE SET DEFAULT)", "CREATE TABLE")
    catalog(w)
    w.command("CREATE INDEX c_by_v ON c(v)", "CREATE INDEX")
    w.command("INSERT INTO p VALUES(1),(2),(3),(4)", "INSERT 0 4")
    w.command("INSERT INTO c VALUES(1,1),(2,1),(3,3),(4,4),(5,NULL)", "INSERT 0 5")
    rejected(w, "DELETE FROM p WHERE k=1")
    rejected(w, "UPDATE p SET k=8 WHERE k=1")
    check_child(w, [1, 1, 3, 4, None])
    w.command("UPDATE p SET k=10 WHERE k=1", "UPDATE 1")
    check_child(w, [10, 10, 3, 4, None])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SAVEPOINT before_delete", "SAVEPOINT", b"T")
    rejected(w, "DELETE FROM p WHERE k IN (3,10)", ready=b"E")
    w.command("ROLLBACK TO before_delete", "ROLLBACK", b"T")
    check_child(w, [10, 10, 3, 4, None], b"T")
    w.command("DELETE FROM p WHERE k IN (3,4)", "DELETE 2", b"T")
    check_child(w, [10, 10, 10, 10, None], b"T")
    w.command("COMMIT", "COMMIT")
    rejected(w, "DELETE FROM p WHERE k=10")
    w.command("ALTER TABLE c ALTER COLUMN v SET DEFAULT 2", "ALTER TABLE")
    w.command("DELETE FROM p WHERE k=10", "DELETE 1")
    check_child(w, [2, 2, 2, 2, None])
    w.query("SELECT id FROM c WHERE v=2 ORDER BY id", rows=[("1",), ("2",), ("3",), ("4",)], tag="SELECT 4")


def composite(w):
    w.command("CREATE TABLE cp(a int,b int, PRIMARY KEY(a,b))", "CREATE TABLE")
    invalid = "CREATE TABLE invalid_fk(x int,y int, FOREIGN KEY(x,y) REFERENCES cp(a,b) "
    rejected(w, invalid + "ON UPDATE SET DEFAULT ON UPDATE SET DEFAULT)", "42601")
    rejected(w, invalid + "ON UPDATE SET DEFAULT (y))", "0A000")
    w.command("CREATE TABLE cc(id int PRIMARY KEY, f int DEFAULT 2, g int DEFAULT 3)", "CREATE TABLE")
    w.command("ALTER TABLE cc ADD CONSTRAINT cc_fk FOREIGN KEY(f,g) REFERENCES cp(a,b) "
              "ON DELETE SET DEFAULT ON UPDATE SET DEFAULT", "ALTER TABLE")
    w.command("INSERT INTO cp VALUES(1,1),(2,3),(1,2)", "INSERT 0 3")
    w.command("INSERT INTO cc VALUES(1,1,1),(2,1,2),(3,NULL,1),(4,1,NULL)", "INSERT 0 4")
    w.command("DELETE FROM cp WHERE b=1", "DELETE 1")
    w.command("UPDATE cp SET a=7 WHERE b=2", "UPDATE 1")
    w.query("SELECT id,f,g FROM cc ORDER BY id",
            rows=[("1", "2", "3"), ("2", "2", "3"), ("3", None, "1"), ("4", "1", None)], tag="SELECT 4")
    rejected(w, "DELETE FROM cp WHERE a=2")


def target_catalog(w):
    w.query("SELECT conname,confdelsetcols,pg_get_constraintdef(oid) AS def FROM pg_constraint "
            "WHERE conname IN ('n_fk','orders_tenant_Owner_fkey','reverse_fk_x_y_fkey') ORDER BY conname",
            fields=[("conname", 19), ("confdelsetcols", 1005), ("def", 25)], tag="SELECT 3",
            rows=[("n_fk", "{2}", "FOREIGN KEY (t, author) REFERENCES tenants(t, k) ON DELETE SET NULL (author)"),
                  ("orders_tenant_Owner_fkey", "{3}", 'FOREIGN KEY (tenant, "Owner") REFERENCES tenants(t, k) '
                   'ON UPDATE SET DEFAULT ON DELETE SET DEFAULT ("Owner")'),
                  ("reverse_fk_x_y_fkey", "{2,1}", "FOREIGN KEY (x, y) REFERENCES tenants(t, k) ON DELETE SET NULL (y, x)")])
    sql = "SELECT confdelsetcols FROM pg_constraint WHERE conname IN ('c_f','reverse_fk_x_y_fkey') ORDER BY conname"
    frames = w.exchange(w.parse(sql) + w.bind(result_format=1) + w.describe_portal() + w.execute() + w.packet(b"S"))
    assert b"".join(kind for kind, _ in frames) == b"12TDDCZ", frames
    assert w.client.row_description_fields(frames) == [(b"confdelsetcols", 2606, 26, 1005, -1, -1, 1)], frames
    array = struct.pack("!IIIIIIhIh", 1, 0, 21, 2, 1, 2, 2, 2, 1)
    assert w.client.data_row_values(frames) == [[None], [array]], frames


def target_rows(w, ready=b"I", deleted=False):
    w.query('SELECT id,tenant,"Owner" FROM orders ORDER BY id', tag="SELECT 4", ready=ready,
            rows=[("1", "1", "0"), ("2", "2", "0" if deleted else "5"), ("3", "9", "0"), ("4", "1", None)])
    w.query("SELECT t,author,extra FROM notes ORDER BY extra", tag="SELECT 3", ready=ready,
            rows=[("1", None, "1"), ("2", None if deleted else "5", "2"), (None, "5", "3")])


def delete_targets(w):
    w.command("CREATE TABLE tenants(t int,k int,PRIMARY KEY(t,k))", "CREATE TABLE")
    invalid = "CREATE TABLE bad_target(x int,y int,z int,FOREIGN KEY(x,y) REFERENCES tenants(t,k) "
    for clause, state in (("ON DELETE SET NULL (z)", "42P10"), ("ON DELETE SET DEFAULT (absent)", "42703"),
                          ("ON UPDATE SET NULL (x)", "0A000"), ("ON DELETE SET DEFAULT ()", "42601"),
                          ("ON DELETE SET NULL (x,)", "42601")):
        rejected(w, invalid + clause + ")", state)
    w.command('CREATE TABLE orders(id int PRIMARY KEY,tenant int NOT NULL DEFAULT 9,"Owner" int DEFAULT 0,'
              'FOREIGN KEY(tenant,"Owner") REFERENCES tenants(t,k) ON DELETE SET DEFAULT ("Owner","Owner") '
              'ON UPDATE SET DEFAULT)', "CREATE TABLE")
    w.command("CREATE TABLE notes(t int, who int, extra int)", "CREATE TABLE")
    alter = "ALTER TABLE notes ADD CONSTRAINT n_fk FOREIGN KEY(t,who) REFERENCES tenants ON DELETE SET NULL "
    rejected(w, alter + "(extra)", "42P10")
    rejected(w, alter + "(missing)", "42703")
    w.command(alter + "(who) NOT VALID", "ALTER TABLE")
    w.command("ALTER TABLE notes VALIDATE CONSTRAINT n_fk", "ALTER TABLE")
    w.command("ALTER TABLE notes RENAME COLUMN who TO author", "ALTER TABLE")
    w.command("CREATE TABLE reverse_fk(x int,y int,FOREIGN KEY(x,y) REFERENCES tenants ON DELETE SET NULL (y,x))",
              "CREATE TABLE")
    target_catalog(w)
    w.command("INSERT INTO tenants VALUES(1,0),(1,5),(2,5),(3,5),(9,0)", "INSERT 0 5")
    w.command("INSERT INTO orders VALUES(1,1,5),(2,2,5),(3,3,5),(4,1,NULL)", "INSERT 0 4")
    w.command("INSERT INTO notes VALUES(1,5,1),(2,5,2),(NULL,5,3)", "INSERT 0 3")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SAVEPOINT before_change", "SAVEPOINT", b"T")
    rejected(w, "DELETE FROM tenants WHERE t=2", ready=b"E")
    w.command("ROLLBACK TO before_change", "ROLLBACK", b"T")
    w.command("DELETE FROM tenants WHERE t=1 AND k=5", "DELETE 1", b"T")
    # The list applies to DELETE only. UPDATE must reset both fields to (9,0).
    w.command("UPDATE tenants SET k=7 WHERE t=3", "UPDATE 1", b"T")
    target_rows(w, b"T")
    w.command("COMMIT", "COMMIT")
    w.command("INSERT INTO tenants VALUES(2,0)", "INSERT 0 1")


def damaged_targets(w, root):
    path = Path(root) / "info" / "orders.stc"
    original = path.read_bytes()
    # The extension follows both ten-byte action names. This FK assigns
    # only the second field, stored as count=1 and zero-based position=1.
    actions = b"setdefaultsetdefault"
    offset = original.index(actions) + len(actions)
    assert original[offset:offset + 2] == bytes([1, 1])
    scratch = path.with_suffix(".replacement")
    try:
        for broken in (bytes([0, 1]), bytes([1, 2]), bytes([2, 1, 1])):
            scratch.write_bytes(original[:offset] + broken + original[offset + 2:])
            scratch.replace(path)
            rejected(w, "DELETE FROM tenants WHERE t=2 AND k=5", "XX001")
    finally:
        scratch.write_bytes(original)
        scratch.replace(path)
    target_rows(w)


def target_defaults(w):
    w.command("CREATE SEQUENCE keep_tenant START 7", "CREATE SEQUENCE")
    w.command("CREATE TABLE links(t int DEFAULT nextval('keep_tenant'),k int DEFAULT 0, "
              "FOREIGN KEY(t,k) REFERENCES tenants ON DELETE SET DEFAULT (k))", "CREATE TABLE")
    w.command("INSERT INTO tenants VALUES(4,0),(4,5),(4,6)", "INSERT 0 3")
    w.command("INSERT INTO links VALUES(4,5),(4,6),(NULL,5),(4,NULL)", "INSERT 0 4")
    w.command("DELETE FROM tenants WHERE t=4 AND k>0", "DELETE 2")
    w.query("SELECT t,k FROM links ORDER BY t,k", tag="SELECT 4",
            rows=[("4", "0"), ("4", "0"), ("4", None), (None, "5")])
    w.query("SELECT nextval('keep_tenant') AS n", rows=[("7",)])
    w.command("CREATE TABLE one_target(v int NOT NULL REFERENCES p(k) ON DELETE SET NULL (v))", "CREATE TABLE")
    w.command("INSERT INTO p VALUES(88)", "INSERT 0 1")
    w.command("INSERT INTO one_target VALUES(88)", "INSERT 0 1")
    rejected(w, "DELETE FROM p WHERE k=88", "23502")
    w.command("DELETE FROM one_target", "DELETE 1")
    w.command("DELETE FROM p WHERE k=88", "DELETE 1")


def text_targets(w, peer):
    w.command("CREATE TABLE pt(a text,b text, PRIMARY KEY(a,b))", "CREATE TABLE")
    w.command("CREATE TABLE ct(tmp int,x text,y text DEFAULT 'none')", "CREATE TABLE")
    w.command("ALTER TABLE ct DROP COLUMN tmp", "ALTER TABLE")
    w.command("ALTER TABLE ct ADD FOREIGN KEY(x,y) REFERENCES pt(a,b) ON DELETE SET DEFAULT (y)", "ALTER TABLE")
    w.command('ALTER TABLE ct RENAME COLUMN y TO "Field"', "ALTER TABLE")
    # Column numbers must retain the hole left by tmp.
    w.query("SELECT conkey,confdelsetcols,pg_get_constraintdef(oid) FROM pg_constraint WHERE conname='ct_x_y_fkey'",
            rows=[("{2,3}", "{3}", 'FOREIGN KEY (x, "Field") REFERENCES pt(a, b) ON DELETE SET DEFAULT ("Field")')])
    w.command("INSERT INTO pt VALUES('','b'),('','none'),('a','b')", "INSERT 0 3")
    w.command("INSERT INTO ct VALUES('a','b'),('a',NULL)", "INSERT 0 2")
    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO ct VALUES('','b')", "INSERT 0 1", b"T")
    wait_then(w, peer, "DELETE FROM pt WHERE a='' AND b='b'", "COMMIT", tag="DELETE 1")
    w.query('SELECT x,"Field" FROM ct ORDER BY x,"Field"', tag="SELECT 3",
            rows=[("", "none"), ("a", "b"), ("a", None)])


def per_row(w):
    w.command("CREATE TABLE a(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("INSERT INTO a VALUES(1),(2),(3),(4),(9)", "INSERT 0 5")
    w.command("CREATE SEQUENCE choices START 2", "CREATE SEQUENCE")
    w.command("CREATE TABLE b(id int PRIMARY KEY, v int DEFAULT nextval('choices') "
              "REFERENCES a(k) ON DELETE SET DEFAULT)", "CREATE TABLE")
    w.command("INSERT INTO b VALUES(1,1),(2,1),(3,1)", "INSERT 0 3")
    w.command("DELETE FROM a WHERE k=9", "DELETE 1")
    w.command("DELETE FROM a WHERE k=1", "DELETE 1")
    w.query("SELECT v FROM b ORDER BY v", rows=[("2",), ("3",), ("4",)], tag="SELECT 3")
    w.query("SELECT nextval('choices') AS n", rows=[("5",)], fields=[("n", 20)])


def concurrency(w, peer):
    w.command("CREATE TABLE owner_fk(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE orders_fk(id int PRIMARY KEY, k int DEFAULT 7 "
              "REFERENCES owner_fk(k) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)", "CREATE TABLE")
    w.command("INSERT INTO owner_fk VALUES(1),(2),(7)", "INSERT 0 3")
    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO orders_fk VALUES(10,1)", "INSERT 0 1", b"T")
    wait_then(w, peer, "DELETE FROM owner_fk WHERE k=1", "COMMIT", tag="DELETE 1")
    w.query("SELECT k FROM orders_fk", rows=[("7",)])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO orders_fk VALUES(20,2)", "INSERT 0 1", b"T")
    wait_then(w, peer, "UPDATE owner_fk SET k=3 WHERE k=2", "ROLLBACK", tag="UPDATE 1")
    w.query("SELECT k FROM orders_fk", rows=[("7",)])
    w.command("INSERT INTO orders_fk VALUES(20,3)", "INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM owner_fk WHERE k=3", "DELETE 1", b"T")
    peer.command("SET lock_timeout='300ms'", "SET")
    rejected(peer, "DELETE FROM owner_fk WHERE k=7", "55P03")
    w.command("ROLLBACK", "ROLLBACK")
    w.query("SELECT id,k FROM orders_fk ORDER BY id", rows=[("10", "7"), ("20", "3")], tag="SELECT 2")


def deferred(w):
    w.command("CREATE TABLE d_parent(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE d_child(v int DEFAULT 12 REFERENCES d_parent(k) "
              "ON DELETE SET DEFAULT DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("INSERT INTO d_parent VALUES(1),(2)", "INSERT 0 2")
    w.command("INSERT INTO d_child VALUES(1),(2)", "INSERT 0 2")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM d_parent WHERE k=1", "DELETE 1", b"T")
    w.query("SELECT v FROM d_child ORDER BY v", rows=[("2",), ("12",)], tag="SELECT 2", ready=b"T")
    w.command("INSERT INTO d_parent VALUES(12)", "INSERT 0 1", b"T")
    w.command("COMMIT", "COMMIT")
    w.command("BEGIN", "BEGIN", b"T")
    rejected(w, "DELETE FROM d_parent WHERE k=12", ready=b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("ALTER TABLE d_child ALTER COLUMN v SET DEFAULT 33", "ALTER TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM d_parent WHERE k=2", "DELETE 1", b"T")
    rejected(w, "COMMIT")
    w.query("SELECT v FROM d_child ORDER BY v", rows=[("2",), ("12",)], tag="SELECT 2")
    w.command("ALTER TABLE d_child ALTER COLUMN v SET DEFAULT NULL", "ALTER TABLE")
    w.command("ALTER TABLE d_child ALTER COLUMN v SET NOT NULL", "ALTER TABLE")
    rejected(w, "DELETE FROM d_parent WHERE k=2", "23502")
    w.query("SELECT k FROM d_parent ORDER BY k", rows=[("2",), ("12",)], tag="SELECT 2")


def self_reference(w):
    w.command("CREATE TABLE tree_default(k int PRIMARY KEY, v int DEFAULT 2 "
              "REFERENCES tree_default(k) ON UPDATE SET DEFAULT ON DELETE SET DEFAULT)", "CREATE TABLE")
    w.command("INSERT INTO tree_default VALUES(2,NULL),(1,1),(3,1)", "INSERT 0 3")
    w.command("UPDATE tree_default SET k=4 WHERE k=1", "UPDATE 1")
    w.query("SELECT k,v FROM tree_default ORDER BY k",
            rows=[("2", None), ("3", "2"), ("4", "2")], tag="SELECT 3")
    rejected(w, "DELETE FROM tree_default WHERE k=2")


def expressions(w):
    w.command("CREATE TABLE labels(k text PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE labeled(id int PRIMARY KEY, k text DEFAULT 'unknown' "
              'CONSTRAINT "Label Link" REFERENCES labels(k) ON DELETE SET DEFAULT)', "CREATE TABLE")
    w.query("SELECT conname,confdeltype FROM pg_constraint WHERE conname='Label Link'",
            fields=[("conname", 19), ("confdeltype", 18)], rows=[("Label Link", "d")])
    w.command("INSERT INTO labels VALUES(''),('blue'),('unknown')", "INSERT 0 3")
    w.command("INSERT INTO labeled VALUES(1,''),(2,'blue'),(3,NULL)", "INSERT 0 3")
    w.command("DELETE FROM labels WHERE k=''", "DELETE 1")
    w.query("SELECT id,k FROM labeled ORDER BY id",
            rows=[("1", "unknown"), ("2", "blue"), ("3", None)], tag="SELECT 3")
    w.command("CREATE TABLE protected(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE checked_child(id int PRIMARY KEY, v int DEFAULT 7 CHECK (v<7) "
              "REFERENCES protected(k) ON UPDATE SET DEFAULT ON DELETE SET DEFAULT)", "CREATE TABLE")
    w.command("INSERT INTO protected VALUES(1),(7)", "INSERT 0 2")
    w.command("INSERT INTO checked_child VALUES(10,1)", "INSERT 0 1")
    rejected(w, "DELETE FROM protected WHERE k=1", "23514")
    w.query("SELECT k FROM protected ORDER BY k", rows=[("1",), ("7",)], tag="SELECT 2")
    w.query("SELECT v FROM checked_child", rows=[("1",)])


def main():
    review = Review("fk_defaults")
    try:
        w = Wire(review.client, review.sock)
        replacements(w)
        composite(w)
        delete_targets(w)
        target_defaults(Wire(review.client, review.sock, extended=True))
        per_row(w)
        expressions(Wire(review.client, review.sock, extended=True))
        self_reference(w)
        deferred(w)
        with peer_socket(review) as sock:
            peer = Wire(review.client, sock)
            text_targets(w, peer)
            concurrency(w, peer)
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        target_catalog(w)
        if review.server:
            damaged_targets(w, review.server["dir"])
        target_rows(w)
        catalog(w)
        check_child(w, [2, 2, 2, 2, None])
        w.command("ALTER TABLE c ALTER COLUMN v DROP DEFAULT", "ALTER TABLE")
        w.command("BEGIN", "BEGIN", b"T")
        w.command("DELETE FROM p WHERE k=2", "DELETE 1", b"T")
        check_child(w, [None] * 5, b"T")
        w.command("DELETE FROM tenants WHERE t=2 AND k=5", "DELETE 1", b"T")
        target_rows(w, b"T", deleted=True)
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_child(w, [2, 2, 2, 2, None])
        target_rows(w)
        w.command("DELETE FROM tenants WHERE t=2 AND k=5", "DELETE 1")
        target_rows(w, deleted=True)
        w.query("SELECT k FROM p", rows=[("2",)])
        w.command("DELETE FROM p WHERE k=2", "DELETE 1")
        check_child(w, [None] * 5)
    finally:
        review.close()


if __name__ == "__main__":
    main()
