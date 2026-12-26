#!/usr/bin/env python3
"""A same-grantor table privilege covers all columns and survives column revocation."""
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def check_role_rollback(review, sql):
    sql("CREATE USER scope_identity WITH PASSWORD 'OnlyTest42!'", tag="CREATE ROLE")
    sql("CREATE GROUP scope_group", tag="CREATE ROLE")
    sql("ALTER GROUP scope_group NOLOGIN", state="42601")
    sql("ALTER GROUP scope_group RENAME TO scope_other", tag="ALTER ROLE")
    sql("DROP GROUP scope_other", tag="DROP ROLE")
    wire = Wire(review.client, review.sock, extended=True)
    wire.command("CREATE USER scope_alias", "CREATE ROLE")
    wire.command("ALTER USER scope_alias NOLOGIN", "ALTER ROLE")
    wire.command("DROP USER scope_alias", "DROP ROLE")
    sql("BEGIN", ready=b"T")
    sql("SET ROLE scope_reader", tag="SET", ready=b"T")
    sql("SAVEPOINT nested", ready=b"T")
    wire.command("SET ROLE scope_guest", "SET", b"T")
    sql("SAVEPOINT nested", ready=b"T")
    sql("RESET ROLE", ready=b"T")
    sql("SELECT id FROM mixed_a", rows=[["1"]], ready=b"T")
    sql("ROLLBACK TO nested", ready=b"T")
    sql("SELECT current_user", rows=[["scope_guest"]], ready=b"T")
    sql("RELEASE nested", ready=b"T")
    sql("ROLLBACK TO nested", ready=b"T")
    sql("SELECT current_user", rows=[["scope_reader"]], ready=b"T")
    sql("SELECT id FROM mixed_a", state="42501", ready=b"E")
    sql("ROLLBACK", tag="ROLLBACK")
    sql("SELECT id FROM mixed_a", rows=[["1"]])
    sql("BEGIN", ready=b"T")
    sql("SET ROLE scope_guest", ready=b"T")
    sql("COMMIT", tag="COMMIT")
    sql("BEGIN", ready=b"T")
    sql("SET SESSION AUTHORIZATION scope_identity", ready=b"T")
    sql("SELECT current_user", rows=[["scope_identity"]], ready=b"T")
    sql("ROLLBACK")
    sql("SELECT current_user", rows=[["scope_guest"]])
    sql("RESET ROLE")
    sql("SELECT id FROM mixed_a", rows=[["1"]])


def restart_or_rollback(review, sql):
    if review.server:
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
    else:
        sql("ROLLBACK")


def check_mixed_privileges(review, sql):
    def check_access(table, role, allowed, update=False):
        sql(f"SET ROLE {role}", tag="SET")
        for col, value in [('id', '1'), ('"Code"', '7'), ('qty', '10')]:
            if col in allowed:
                sql(f"SELECT {col} FROM {table}", rows=[[value]], tag="SELECT 1")
            else:
                sql(f"SELECT {col} FROM {table}", state="42501")
        sql(f"UPDATE {table} SET qty=10", tag="UPDATE 1" if update else None,
            state=None if update else "42501")
        sql("RESET ROLE", tag="RESET")

    for table in ("mixed_a", "mixed_b"):
        sql(f'CREATE TABLE {table}(id integer, "Code" integer, qty integer)', tag="CREATE TABLE")
        sql(f"INSERT INTO {table} VALUES(1,7,10)", tag="INSERT 0 1")
    sql("CREATE TABLE mixed_other (id integer)", tag="CREATE TABLE")
    check_role_rollback(review, sql)
    sql("CREATE ROLE scope_leaf", tag="CREATE ROLE")
    sql('GRANT INSERT, UPDATE, SELECT(id) ON mixed_a TO scope_reader', tag="GRANT")
    check_access("mixed_a", "scope_reader", {"id"}, True)
    sql("SET ROLE scope_reader")
    sql("INSERT INTO mixed_a VALUES(2,8,11)", tag="INSERT 0 1")
    sql("RESET ROLE")
    sql("DELETE FROM mixed_a WHERE id=2", tag="DELETE 1")
    sql("REVOKE SELECT(id), INSERT, UPDATE ON mixed_a FROM scope_reader", tag="REVOKE")
    check_access("mixed_a", "scope_reader", set())

    # The second target has no Code column. Neither table may change.
    sql('GRANT UPDATE, SELECT("Code") ON mixed_a,mixed_other TO scope_reader', state="42703")
    sql("GRANT INSERT, DELETE(id) ON mixed_a TO scope_reader", state="0LP01")
    sql("GRANT SELECT, SELECT(missing) ON mixed_a TO scope_reader", state="42703")
    check_access("mixed_a", "scope_reader", set())
    rights = 'SELECT("Code", id), UPDATE, SELECT(id)'
    targets = 'TABLE mixed_a, mixed_b'
    roles = 'scope_reader, scope_guest'
    grant = f'GRANT {rights} ON {targets} TO {roles}'
    revoke = f'REVOKE {rights} ON {targets} FROM {roles}'
    sql("BEGIN", ready=b"T")
    sql("SAVEPOINT mixed", ready=b"T")
    sql(grant, tag="GRANT", ready=b"T")
    sql("ROLLBACK TO mixed", ready=b"T")
    sql("COMMIT", tag="COMMIT")
    check_access("mixed_b", "scope_guest", set())
    wire = Wire(review.client, review.sock, extended=True)
    wire.command(grant, "GRANT")
    wire.query('REVOKE UPDATE, SELECT("Code") ON mixed_a,mixed_other FROM scope_reader',
               state="42703", tag=None)
    sql("BEGIN", ready=b"T")
    sql(revoke, tag="REVOKE", ready=b"T")
    restart_or_rollback(review, sql)
    for role in ("scope_reader", "scope_guest"):
        for table in ("mixed_a", "mixed_b"):
            check_access(table, role, {'"Code"', "id"}, True)
    sql("SET ROLE scope_guest")
    sql('SELECT "Code" AS visible FROM mixed_a WHERE id=1', rows=[["7"]])
    sql('SELECT "Code" FROM mixed_a WHERE qty=10', state="42501")
    sql('SELECT id FROM mixed_a ORDER BY qty', state="42501")
    sql("RESET ROLE")
    Wire(review.client, review.sock, extended=True).command(revoke, "REVOKE")
    for role in ("scope_reader", "scope_guest"):
        check_access("mixed_a", role, set())

    if review.server:
        # Unsupported ACL combinations must fail without granting UPDATE
        # or widening the existing delegation to other columns.
        sql("CREATE TABLE mixed_marker (id int, __grant__ int)")
        sql("GRANT SELECT(__grant__), UPDATE ON mixed_marker TO scope_guest", state="0A000")
        sql("GRANT SELECT(id) ON mixed_a TO scope_guest WITH GRANT OPTION")
        sql("GRANT UPDATE, SELECT(qty) ON mixed_a TO scope_guest", state="0A000")
        check_access("mixed_a", "scope_guest", {"id"})
        sql("REVOKE SELECT(id) ON mixed_a FROM scope_guest")

    # A column option is not a table option. Partial CASCADE must retain
    # the other column at every level of the delegation chain.
    sql(f'GRANT {rights} ON mixed_a TO scope_reader WITH GRANT OPTION', tag="GRANT")
    sql("SET ROLE scope_reader")
    sql("GRANT SELECT(qty) ON mixed_a TO scope_guest", tag="GRANT")
    sql(f'GRANT {rights} ON mixed_a TO scope_guest WITH GRANT OPTION', tag="GRANT")
    sql("RESET ROLE")
    sql("SET ROLE scope_guest")
    sql(f'GRANT {rights} ON mixed_a TO scope_leaf', tag="GRANT")
    sql("RESET ROLE")
    cut = "REVOKE UPDATE, SELECT(id) ON mixed_a FROM scope_reader"
    sql(cut, state="2BP01")
    check_access("mixed_a", "scope_leaf", {'"Code"', "id"}, True)
    sql(cut + " CASCADE", tag="REVOKE")
    for role in ("scope_reader", "scope_guest", "scope_leaf"):
        check_access("mixed_a", role, {'"Code"'})
    sql('GRANT UPDATE, SELECT("Code"), SELECT ON mixed_b TO scope_reader', tag="GRANT")
    sql('REVOKE UPDATE, SELECT(id) ON mixed_b FROM scope_reader', tag="REVOKE")
    check_access("mixed_b", "scope_reader", {'"Code"', "id", "qty"})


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
        # A standalone column grant used to survive all three abort paths.
        for boundary in ("rollback", "savepoint", "restart"):
            sql("BEGIN", ready=b"T")
            if boundary == "savepoint":
                sql("SAVEPOINT before_column", ready=b"T")
            sql(grant_id, tag="GRANT", ready=b"T")
            if boundary == "savepoint":
                sql("ROLLBACK TO before_column", ready=b"T")
                sql("COMMIT", tag="COMMIT")
            elif boundary == "restart":
                restart_or_rollback(review, sql)
            else:
                sql("ROLLBACK", tag="ROLLBACK")
            access("scope_reader", False, False)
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
        restart_or_rollback(review, sql)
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
        check_mixed_privileges(review, sql)
        print(f"Table grant scope checks passed: {commands.checks}")
    finally:
        review.close()


if __name__ == "__main__":
    main()
