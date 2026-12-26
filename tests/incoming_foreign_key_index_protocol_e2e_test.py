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
            delta = tuple(a-b for a,b in zip(scan_counts(w, "copy_fk"), before))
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
            tag="SELECT 4", rows=[("0",),("1",),("2",),("3",)])


def duplicates(w):
    w.command("CREATE TABLE batch_fk(k bigint PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE refs_fk(id integer PRIMARY KEY, k bigint REFERENCES batch_fk(k) "
              "ON UPDATE CASCADE ON DELETE SET NULL)", "CREATE TABLE")
    w.command("INSERT INTO batch_fk VALUES(-9223372036854775808),(-1),(0),(9223372036854775807)",
              "INSERT 0 4")
    w.command("INSERT INTO refs_fk VALUES (1,NULL),(2,0),(3,-1),(4,-1),(5,-9223372036854775808),"
              "(6,9223372036854775807)", "INSERT 0 6")
    w.command("CREATE INDEX refs_by_key ON refs_fk(k)", "CREATE INDEX")
    w.command("UPDATE batch_fk SET k=7 WHERE k=-1", "UPDATE 1")
    w.query("SELECT id FROM refs_fk WHERE k=7 ORDER BY id", rows=[("3",),("4",)], tag="SELECT 2")
    w.command("DELETE FROM batch_fk WHERE k IN (-9223372036854775808,7,0)", "DELETE 3")
    check_after(w)


def check_after(w):
    rows = [(str(i), None) for i in range(1, 6)] + [("6", "9223372036854775807")]
    w.query("SELECT id,k FROM refs_fk ORDER BY id", rows=rows, tag="SELECT 6",
            fields=[("id", 23),("k", 20)])
    w.query("SELECT count(*) AS n FROM copy_fk", rows=[("127",)], fields=[("n", 20)])


def main():
    review = Review("incoming_index")
    try:
        w = Wire(review.client, review.sock)
        cascade(w, bool(review.server))
        duplicates(w)
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
            check_after(w)
            w.query("INSERT INTO refs_fk VALUES(7,7)", state="23503", tag=None)
    finally:
        review.close()


if __name__ == "__main__":
    main()
