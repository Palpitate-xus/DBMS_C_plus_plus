#!/usr/bin/env python3
"""A same-grantor table privilege covers all columns and survives column revocation."""
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review


def main():
    review = Review("TABLE_GRANT_SCOPE")
    commands = BinaryCopy(review, "scope_items")
    sql = commands.command

    def access(role, can_id, can_note):
        sql(f"SET ROLE {role}")
        for field, allowed, value in [("id", can_id, "1"), ("note", can_note, "x")]:
            sql(f"SELECT {field} FROM scope_items", rows=[[value]] if allowed else None,
                state=None if allowed else "42501")
        sql("RESET ROLE")

    grant_table = "GRANT SELECT ON scope_items TO scope_reader"
    grant_id = "GRANT SELECT(id) ON scope_items TO scope_reader"
    revoke_id = "REVOKE SELECT(id) ON scope_items FROM scope_reader"
    revoke_table = "REVOKE SELECT ON scope_items FROM scope_reader"
    try:
        sql("CREATE ROLE scope_reader")
        sql("CREATE ROLE scope_guest")
        sql("CREATE TABLE scope_items (id integer, note text)")
        sql("INSERT INTO scope_items VALUES (1,'x')")
        sql(grant_id)
        sql("GRANT SELECT(note) ON scope_items TO scope_reader")
        sql("REVOKE SELECT(note) ON scope_items FROM scope_reader")
        access("scope_reader", True, False)
        sql("BEGIN", ready=b"T")
        sql("SAVEPOINT before_table", ready=b"T")
        sql(grant_table, tag="GRANT", ready=b"T")
        sql("ROLLBACK TO before_table", ready=b"T")
        sql("COMMIT")
        access("scope_reader", True, False)
        sql("BEGIN", ready=b"T")
        sql(grant_table, ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
        else:
            sql("ROLLBACK")
        access("scope_reader", True, False)
        sql(grant_table)
        access("scope_reader", True, True)
        sql(grant_id)
        sql(revoke_id)
        access("scope_reader", True, True)
        sql(revoke_table)
        access("scope_reader", False, False)
        sql(grant_id)
        sql(grant_table + " WITH GRANT OPTION")
        sql("SET ROLE scope_reader")
        sql("GRANT SELECT ON scope_items TO scope_guest")
        sql("RESET ROLE")
        sql(revoke_id)
        access("scope_reader", True, True)
        access("scope_guest", True, True)
        sql(revoke_table, state="2BP01")
        sql(revoke_table + " CASCADE")
        access("scope_guest", False, False)
        access("scope_reader", False, False)
        if review.server:
            # The legacy file cannot encode different options at both levels.
            sql(grant_table)
            sql(grant_id + " WITH GRANT OPTION", state="0A000")
            access("scope_reader", True, True)
            sql(revoke_table)
            sql(grant_id + " WITH GRANT OPTION")
            sql(grant_table, state="0A000")
            access("scope_reader", True, False)
        print(f"Table grant scope checks passed: {commands.checks}")
    finally:
        review.close()


if __name__ == "__main__":
    main()
