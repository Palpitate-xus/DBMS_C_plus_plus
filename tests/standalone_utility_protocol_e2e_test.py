#!/usr/bin/env python3
"""A single Execute must not invent an explicit transaction for utility SQL."""
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review("STANDALONE_UTILITY")
    simple = Wire(review.client, review.sock)
    extended = Wire(review.client, review.sock, extended=True)
    try:
        simple.command("CREATE TABLE maintenance_rows(id int PRIMARY KEY)", "CREATE TABLE")
        simple.command("INSERT INTO maintenance_rows VALUES(1)", "INSERT 0 1")
        vacuum = "VACUUM maintenance_rows"
        for wire in (simple, extended):
            wire.command(vacuum, "VACUUM")
            wire.command("VACUUM (ANALYZE) maintenance_rows", "VACUUM")
            for sql in (vacuum, "ALTER SYSTEM SET seq_page_cost=7",
                        "CREATE DATABASE maintenance_blocked", "DROP DATABASE maintenance_blocked"):
                wire.command("BEGIN", "BEGIN", b"T")
                wire.query(sql, tag=None, state="25001", ready=b"E")
                wire.command("ROLLBACK", "ROLLBACK")
            # A prior statement in the same unsynchronized batch prevents
            # VACUUM. The preceding row and command tag are still delivered.
            messages = wire.send_statements("SELECT 1", vacuum)
            result = review.runner.decode_wire_result(messages)
            assert result[:2] == ([["1"]], "25001"), result
            assert [body for kind, body in messages if kind == b"C"] == [b"SELECT 1\0"]
            assert messages[-1] == (b"Z", b"I")
            wire.query("SELECT id FROM maintenance_rows", rows=[("1",)])
        # Only change the settings and databases of the disposable local
        # server. An externally provided reference may be shared by others.
        if review.server:
            for wire in (simple, extended):
                wire.command("CREATE DATABASE maintenance_db", "CREATE DATABASE")
                wire.command("DROP DATABASE maintenance_db", "DROP DATABASE")
                wire.command("ALTER SYSTEM SET seq_page_cost=7", "ALTER SYSTEM")
                wire.query("SELECT pg_reload_conf()", rows=[("t",)])
        messages = extended.send_statements(vacuum, "SELECT id FROM maintenance_rows")
        result = review.runner.decode_wire_result(messages)
        assert result[:2] == ([["1"]], None), result
        assert [body for kind, body in messages if kind == b"C"] == [b"VACUUM\0", b"SELECT 1\0"]
        assert messages[-1] == (b"Z", b"I")
    finally:
        review.close()
    print("[STANDALONE UTILITY] simple and extended transaction boundaries passed")


if __name__ == "__main__":
    main()
