#!/usr/bin/env python3
"""Check referenced keys against indexed, nullable and duplicate child values."""
from compat.numeric_type_review import Review
from integer_parameter_cast_index_protocol_e2e_test import scan_counts
from session_setting_functions_protocol_e2e_test import Wire, runner


def cascade(w, local):
    w.command("CREATE TABLE pk_fk(k integer PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE copy_fk(k integer PRIMARY KEY REFERENCES pk_fk(k) "
              "ON UPDATE CASCADE ON DELETE CASCADE)", "CREATE TABLE")
    w.command("INSERT INTO pk_fk SELECT i FROM generate_series(-64,63) g(i)", "INSERT 0 128")
    w.command("INSERT INTO copy_fk SELECT k FROM pk_fk", "INSERT 0 128")

    def probe(sql, tag):
        before = scan_counts(w, "copy_fk") if local else None
        w.command(sql, tag)
        if local:
            delta = tuple(a - b for a, b in zip(scan_counts(w, "copy_fk"), before))
            assert delta == (0, 0, 1, 1), (sql, delta)

    probe("UPDATE pk_fk SET k=105 WHERE k=-5", "UPDATE 1")
    w.query("SELECT k FROM copy_fk WHERE k IN(-5,105)", rows=[("105",)], fields=[("k", 23)])
    probe("DELETE FROM pk_fk WHERE k=105", "DELETE 1")
    w.query("SELECT k FROM copy_fk WHERE k IN(-5,105)", tag="SELECT 0", fields=[("k", 23)])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SAVEPOINT s", "SAVEPOINT", b"T")
    w.command("DELETE FROM pk_fk WHERE k IN (0,1,2,3)", "DELETE 4", b"T")
    w.query("SELECT k FROM copy_fk WHERE k IN(0,1,2,3)", tag="SELECT 0", ready=b"T")
    w.command("ROLLBACK TO s", "ROLLBACK", b"T")
    w.command("COMMIT", "COMMIT")
    w.query("SELECT k FROM copy_fk WHERE k IN(0,1,2,3) ORDER BY k",
            tag="SELECT 4", rows=[("0",), ("1",), ("2",), ("3",)])


def duplicates(w):
    w.command("CREATE TABLE batch_fk(k bigint PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE refs_fk(id integer PRIMARY KEY, k bigint REFERENCES batch_fk(k) "
              "ON UPDATE CASCADE ON DELETE SET NULL)", "CREATE TABLE")
    w.command("INSERT INTO batch_fk VALUES(-9223372036854775808), (-1), (0), (9223372036854775807)",
              "INSERT 0 4")
    w.command("INSERT INTO refs_fk VALUES (1,NULL), (2,0), (3,-1), (4,-1), (5,-9223372036854775808),"
              "(6,9223372036854775807)", "INSERT 0 6")
    w.command("CREATE INDEX refs_by_key ON refs_fk(k)", "CREATE INDEX")
    w.command("UPDATE batch_fk SET k=7 WHERE k=-1", "UPDATE 1")
    w.query("SELECT id FROM refs_fk WHERE k=7 ORDER BY id", rows=[("3",), ("4",)], tag="SELECT 2")
    w.command("DELETE FROM batch_fk WHERE k IN (-9223372036854775808,7,0)", "DELETE 3")
    check_after(w)


def check_after(w):
    rows = [(str(i), None) for i in range(1, 6)] + [("6", "9223372036854775807")]
    w.query("SELECT id,k FROM refs_fk ORDER BY id", rows=rows, tag="SELECT 6",
            fields=[("id", 23), ("k", 20)])
    w.query("SELECT count(*) AS n FROM copy_fk", rows=[("127",)], fields=[("n", 20)])


def self_reference(w):
    for action, state in (("RESTRICT", "23001"), ("NO ACTION", "23503")):
        w.command("CREATE TABLE tree_fk(k int PRIMARY KEY, v int REFERENCES tree_fk(k) "
                  f"ON UPDATE {action} ON DELETE {action})", "CREATE TABLE")
        w.command("INSERT INTO tree_fk VALUES(1,1), (2,1)", "INSERT 0 2")
        w.query("UPDATE tree_fk SET k=11 WHERE k=1", state=state, tag=None)
        w.query("DELETE FROM tree_fk WHERE k=1", state=state, tag=None)
        w.command("DELETE FROM tree_fk WHERE k=2", "DELETE 1")
        w.query("UPDATE tree_fk SET k=11 WHERE k=1", state=state, tag=None)
        w.command("DELETE FROM tree_fk WHERE k=1", "DELETE 1")
        w.command("DROP TABLE tree_fk", "DROP TABLE")


def restrict(w, local):
    w.command("CREATE TABLE owner_fk(k int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE dependent_fk(id int PRIMARY KEY, k int REFERENCES owner_fk(k) "
              "ON DELETE RESTRICT ON UPDATE RESTRICT)", "CREATE TABLE")
    w.command("INSERT INTO owner_fk VALUES(1),(2),(3),(4)", "INSERT 0 4")
    w.command("INSERT INTO dependent_fk VALUES(10,2), (11,2), (12,NULL)", "INSERT 0 3")
    w.command("CREATE INDEX partial_fk ON dependent_fk(k) WHERE id=50", "CREATE INDEX")
    w.query("DELETE FROM owner_fk WHERE k IN(1,2,3) RETURNING k", state="23001", tag=None)
    w.query("UPDATE owner_fk SET k=12 WHERE k=2 RETURNING k", state="23001", tag=None)
    w.query("SELECT k FROM owner_fk ORDER BY k", rows=[("1",), ("2",), ("3",), ("4",)], tag="SELECT 4")
    w.command("DROP INDEX partial_fk", "DROP INDEX")
    w.command("CREATE INDEX full_fk ON dependent_fk(k)", "CREATE INDEX")
    for sql in ("DELETE FROM owner_fk WHERE k=2", "UPDATE owner_fk SET k=12 WHERE k=2"):
        before = scan_counts(w, "dependent_fk") if local else None
        w.query(sql, state="23001", tag=None)
        if local:
            delta = tuple(a - b for a, b in zip(scan_counts(w, "dependent_fk"), before))
            assert delta == (0, 0, 1, 1), (sql, delta)
    w.command("DELETE FROM dependent_fk WHERE id=10", "DELETE 1")
    w.query("DELETE FROM owner_fk WHERE k=2", state="23001", tag=None)
    w.command("DELETE FROM dependent_fk WHERE id=11", "DELETE 1")
    w.command("DELETE FROM owner_fk WHERE k=2", "DELETE 1")
    w.query("SELECT k FROM owner_fk ORDER BY k", rows=[("1",), ("3",), ("4",)], tag="SELECT 3")


def composite(w, local):
    w.command("CREATE TABLE p_pair(a smallint, b bigint, PRIMARY KEY(a,b))", "CREATE TABLE")
    w.command("INSERT INTO p_pair VALUES(-1,9223372036854775807), (0,0), (1,0), (2,0)", "INSERT 0 4")
    w.command("CREATE TABLE c_pair(id int PRIMARY KEY, x bigint, y smallint, "
              "FOREIGN KEY(x,y) REFERENCES p_pair(b,a))", "CREATE TABLE")
    w.command("INSERT INTO c_pair VALUES (1,NULL,0), (2,0,NULL), (3,0,1), (4,0,1)", "INSERT 0 4")
    w.command("CREATE INDEX some_pairs ON c_pair(y,x) WHERE id=1", "CREATE INDEX")
    w.query("DELETE FROM p_pair WHERE a=1", state="23503", tag=None)
    w.command("DELETE FROM p_pair WHERE a=0", "DELETE 1")
    w.command("CREATE INDEX all_pairs ON c_pair(y,x)", "CREATE INDEX")
    w.command("INSERT INTO c_pair SELECT i,0,1 FROM generate_series(5,1024) g(i)", "INSERT 0 1020")
    w.command("INSERT INTO c_pair VALUES(1025,9223372036854775807,-1)", "INSERT 0 1")
    for table, condition, state in (("c_pair", "a=-1", "23503"), ("c_pair", "a=1", "23503"),
                                    ("pk_pair", "a=2", "23001")):
        if table == "pk_pair":
            w.command("CREATE TABLE pk_pair(x bigint, y smallint, PRIMARY KEY(y,x), "
                      "FOREIGN KEY(x,y) REFERENCES p_pair(b,a) ON DELETE RESTRICT ON UPDATE RESTRICT)",
                      "CREATE TABLE")
            w.command("INSERT INTO pk_pair VALUES(0,2)", "INSERT 0 1")
        for stmt in ("DELETE FROM p_pair", "UPDATE p_pair SET b=15"):
            before = scan_counts(w, table) if local else None
            sql = f"{stmt} WHERE {condition}"
            w.query(sql, state=state, tag=None)
            if local:
                delta = tuple(a - b for a, b in zip(scan_counts(w, table), before))
                assert delta == (0, 0, 1, 1), (sql, table, delta)
    w.command("DELETE FROM c_pair WHERE id=3", "DELETE 1")
    w.query("DELETE FROM p_pair WHERE a=1", state="23503", tag=None)
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM c_pair WHERE id=1025", "DELETE 1", b"T")
    w.command("DELETE FROM p_pair WHERE a=-1", "DELETE 1", b"T")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("REINDEX INDEX all_pairs", "REINDEX")
    check_pairs(w)


def check_pairs(w):
    w.query("DELETE FROM p_pair WHERE a=-1", state="23503", tag=None)
    w.query("UPDATE p_pair SET a=5 WHERE a=2", state="23001", tag=None)
    w.query("SELECT a FROM p_pair ORDER BY a", rows=[("-1",), ("1",), ("2",)], tag="SELECT 3")


def deferred_pair(w):
    w.command("CREATE TABLE p_late(a int,b int,PRIMARY KEY(a,b))", "CREATE TABLE")
    w.command("CREATE TABLE c_late(x int,y int, CONSTRAINT fk_late FOREIGN KEY(x,y) "
              "REFERENCES p_late(b,a) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("CREATE INDEX late_pair ON c_late(y,x)", "CREATE INDEX")
    w.command("INSERT INTO p_late VALUES(1,2),(2,1)", "INSERT 0 2")
    w.command("INSERT INTO c_late VALUES(2,1)", "INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM p_late WHERE a=1", "DELETE 1", b"T")
    w.command("INSERT INTO p_late VALUES(1,2)", "INSERT 0 1", b"T")
    w.command("COMMIT", "COMMIT")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("UPDATE p_late SET b=5 WHERE a=1", "UPDATE 1", b"T")
    w.query("SET CONSTRAINTS fk_late IMMEDIATE", tag=None, state="23503", ready=b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM p_late WHERE a=1", "DELETE 1", b"T")
    w.command("DELETE FROM c_late WHERE x=2", "DELETE 1", b"T")
    w.command("SET CONSTRAINTS fk_late IMMEDIATE", "SET CONSTRAINTS", b"T")
    w.command("COMMIT", "COMMIT")
    w.query("SELECT a,b FROM p_late", rows=[("2", "1")])


def main():
    review = Review("incoming_index")
    try:
        w = Wire(review.client, review.sock)
        cascade(w, bool(review.server))
        duplicates(w)
        restrict(w, bool(review.server))
        self_reference(w)
        composite(w, bool(review.server))
        deferred_pair(w)
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
            check_after(w)
            check_pairs(w)
            w.query("INSERT INTO refs_fk VALUES(7,7)", state="23503", tag=None)
    finally:
        review.close()


if __name__ == "__main__":
    main()
