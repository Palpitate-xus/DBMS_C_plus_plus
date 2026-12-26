#!/usr/bin/env python3
"""Exercise SET DEFAULT through the wire protocol and after abrupt restarts."""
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
        if review.server:
            # PostgreSQL permits this subset. Refuse it here until the column
            # list can be stored and replayed without changing unrelated keys.
            rejected(w, "CREATE TABLE subset_fk(x int,y int, FOREIGN KEY(x,y) REFERENCES cp(a,b) "
                     "ON DELETE SET DEFAULT (y))", "0A000")
        per_row(w)
        expressions(Wire(review.client, review.sock, extended=True))
        self_reference(w)
        deferred(w)
        with peer_socket(review) as sock:
            concurrency(w, Wire(review.client, sock))
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        catalog(w)
        check_child(w, [2, 2, 2, 2, None])
        w.command("ALTER TABLE c ALTER COLUMN v DROP DEFAULT", "ALTER TABLE")
        w.command("BEGIN", "BEGIN", b"T")
        w.command("DELETE FROM p WHERE k=2", "DELETE 1", b"T")
        check_child(w, [None] * 5, b"T")
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_child(w, [2, 2, 2, 2, None])
        w.query("SELECT k FROM p", rows=[("2",)])
        w.command("DELETE FROM p WHERE k=2", "DELETE 1")
        check_child(w, [None] * 5)
    finally:
        review.close()


if __name__ == "__main__":
    main()
