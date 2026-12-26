"""Repeated parameterized reads must see current domain rules after DDL."""
from contextlib import closing

from compat.numeric_type_review import Review
from incoming_foreign_key_lock_protocol_e2e_test import peer_socket
from session_setting_functions_protocol_e2e_test import Wire, runner


def check_key(w, key, value, ready=b"I"):
    sql = "SELECT amount FROM command_values WHERE id=" + str(key)
    w.query(sql, fields=[("amount", 23)], rows=[(str(value),)], ready=ready)
    frames = w.exchange(w.bind(name=b"by_id", arguments=(str(key).encode(),)) +
                        w.describe_portal() + w.execute() + w.packet(b"S"))
    w.check(sql, frames, fields=[("v", 23)], rows=[(str(value),)], ready=ready)


def exercise(w, other):
    w.command("CREATE DOMAIN positive_value AS integer DEFAULT 19 CHECK (VALUE > 0)", "CREATE DOMAIN")
    plain = "CREATE TABLE command_values(id int PRIMARY KEY,amount int)"
    w.command(plain, "CREATE TABLE")
    w.command("INSERT INTO command_values VALUES (1,-5)", "INSERT 0 1")
    sql = "SELECT amount::integer AS v FROM command_values WHERE id=$1"
    frames = w.exchange(w.parse(sql, name=b"by_id", oids=(23,)) + w.packet(b"S"))
    assert b"".join(kind for kind, _ in frames) == b"1Z", frames
    w.command("BEGIN", "BEGIN", b"T")
    check_key(w, 1, -5, b"T")
    w.command("SAVEPOINT before_rename", "SAVEPOINT", b"T")
    w.command("ALTER TABLE command_values RENAME COLUMN amount TO total", "ALTER TABLE", b"T")
    w.query("SELECT total FROM command_values WHERE id=1", rows=[("-5",)], ready=b"T")
    w.command("ROLLBACK TO before_rename", "ROLLBACK", b"T")
    check_key(w, 1, -5, b"T")
    w.command("COMMIT", "COMMIT")

    other.command("DROP TABLE command_values", "DROP TABLE")
    other.command("CREATE TABLE command_values(id int PRIMARY KEY,amount positive_value)", "CREATE TABLE")
    w.command("INSERT INTO command_values(id) VALUES(2)", "INSERT 0 1")
    check_key(w, 2, 19)
    w.query("UPDATE command_values SET amount=-1 WHERE id=2", state="23514", tag=None)
    check_key(w, 2, 19)
    other.command("ALTER DOMAIN positive_value SET DEFAULT 31", "ALTER DOMAIN")
    w.command("INSERT INTO command_values(id) VALUES(3)", "INSERT 0 1")
    check_key(w, 3, 31)
    other.command("DROP TABLE command_values", "DROP TABLE")
    other.command(plain, "CREATE TABLE")
    w.command("INSERT INTO command_values VALUES (4,-1)", "INSERT 0 1")
    check_key(w, 4, -1)


def main():
    review = Review("command_domain")
    try:
        w = Wire(review.client, review.sock)
        with closing(peer_socket(review)) as peer:
            exercise(w, Wire(review.client, peer))
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        w.query("SELECT amount FROM command_values WHERE id=4", fields=[("amount", 23)], rows=[("-1",)])
        w.command("DROP TABLE command_values", "DROP TABLE")
        w.command("DROP DOMAIN positive_value", "DROP DOMAIN")
    finally:
        review.close()


if __name__ == "__main__":
    main()
