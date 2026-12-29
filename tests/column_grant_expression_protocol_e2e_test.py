#!/usr/bin/env python3
"""Read expressions through a column grant over simple and extended queries."""

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def exercise(review):
    command = Wire(review.client, review.sock).command
    command("CREATE ROLE report_reader", "CREATE ROLE")
    command("CREATE SCHEMA reports", "CREATE SCHEMA")
    command("GRANT USAGE ON SCHEMA reports TO report_reader", "GRANT")
    command("CREATE TABLE reports.items(id integer, label text)", "CREATE TABLE")
    command("CREATE TABLE totals(i integer, memo text)", "CREATE TABLE")
    command("INSERT INTO totals VALUES (1,'first'), (2,'second'), (3,NULL)", "INSERT 0 3")
    command('CREATE TABLE reports.quarter ("Units Sold" int, details text)', "CREATE TABLE")
    command("INSERT INTO reports.quarter VALUES (9,'west')", "INSERT 0 1")
    command('GRANT SELECT ("Units Sold") ON reports.quarter TO report_reader', "GRANT")
    command("SET ROLE report_reader", "SET")
    readers = [Wire(review.client, review.sock, extended) for extended in (False, True)]

    def denied(sql, table="totals"):
        for wire in readers:
            messages = wire.send_statements(sql)
            wire.check(sql, messages, state="42501", tag=None)
            _, _, message, _, _ = review.runner.decode_wire_result(messages)
            assert message == "permission denied for table " + table, (sql, message)

    denied("SELECT * FROM reports.items", "items")
    denied("SELECT i FROM totals")
    denied("INSERT INTO totals VALUES (4, 'fourth')")
    denied("UPDATE totals SET i=4")
    denied("DELETE FROM totals")
    command("RESET ROLE", "RESET")
    command("GRANT SELECT (i) ON totals TO report_reader", "GRANT")
    command("SET ROLE report_reader", "SET")

    def read(sql, values, oid=23):
        for wire in readers:
            wire.query(sql, fields=[("v", oid)], rows=[(str(v),) for v in values],
                       tag="SELECT " + str(len(values)))

    read("SELECT i+1 AS v FROM totals ORDER BY i", [2, 3, 4])
    read("SELECT -t.i AS v FROM totals AS t ORDER BY t.i", [-1, -2, -3])
    read("SELECT 42 AS v FROM totals WHERE i > 1 ORDER BY i", [42, 42])
    read("SELECT abs(i-2) AS v FROM totals ORDER BY i", [1, 0, 1])
    read("SELECT coalesce(i, 0) AS v FROM totals ORDER BY i DESC", [3, 2, 1])
    read("SELECT i * i AS v FROM totals WHERE i > 1 ORDER BY v DESC", [9, 4])
    read("SELECT CASE WHEN i=2 THEN -1 ELSE i END AS v FROM totals ORDER BY i", [1, -1, 3])
    read("SELECT COUNT(*) AS v FROM totals", [3], 20)
    read("SELECT SUM(i + 1) AS v FROM totals", [9], 20)
    read('SELECT q."Units Sold" + 1 AS v FROM reports.quarter AS q', [10])
    extended = readers[1]
    name = b"column_arithmetic"
    sql = "SELECT t.i + $1 AS v FROM totals t WHERE t.i >= $2 ORDER BY t.i"
    messages = extended.exchange(extended.parse(sql, name, (23, 23)) + extended.packet(b"S"))
    assert messages == [(b"1", b""), (b"Z", b"I")], messages
    for arguments, rows in [([b"8", b"2"], [("10",), ("11",)]), ([b"3", b"4"], [])]:
        messages = extended.exchange(extended.bind(name, arguments) + extended.describe_portal() +
                                     extended.execute() + extended.packet(b"S"))
        extended.check(sql, messages, rows=rows, fields=[("v", 23)], tag="SELECT " + str(len(rows)))
    denied("SELECT * FROM totals")
    denied("SELECT memo FROM totals")
    denied("SELECT i FROM totals WHERE memo='first'")
    denied("SELECT i FROM totals ORDER BY memo")
    command("BEGIN", "BEGIN", b"T")
    command("SAVEPOINT checkpoint", "SAVEPOINT", b"T")
    readers[0].query("SELECT memo FROM totals", state="42501", tag=None, ready=b"E")
    command("ROLLBACK TO checkpoint", "ROLLBACK", b"T")
    readers[0].query("SELECT i+1 AS v FROM totals WHERE i=1", rows=[("2",)], fields=[("v", 23)], ready=b"T")
    command("COMMIT", "COMMIT")
    command("RESET ROLE", "RESET")
    command("GRANT SELECT (memo) ON totals TO report_reader", "GRANT")
    command("SET ROLE report_reader", "SET")
    for wire in readers:
        wire.query("SELECT * FROM totals ORDER BY i", fields=[("i", 23), ("memo", 25)],
                   rows=[("1", "first"), ("2", "second"), ("3", None)], tag="SELECT 3")
    command("RESET ROLE", "RESET")

    # This column shares its ACL file with other grants. Check that rewriting
    # the file preserves its exact spelling, including after transaction undo.
    revoke = 'REVOKE SELECT ("Units Sold") ON reports.quarter FROM report_reader'
    command("BEGIN", "BEGIN", b"T")
    command(revoke, "REVOKE", b"T")
    command("ROLLBACK", "ROLLBACK")
    if review.server:
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
        for wire in readers:
            wire.sock = review.sock
        command = readers[0].command
    command("SET ROLE report_reader", "SET")
    read('SELECT "Units Sold" AS v FROM reports.quarter', [9])
    command("RESET ROLE", "RESET")
    command(revoke, "REVOKE")
    command("SET ROLE report_reader", "SET")
    denied('SELECT "Units Sold" FROM reports.quarter', "quarter")
    command("RESET ROLE", "RESET")


if __name__ == "__main__":
    connection = Review("COLUMN_GRANT_EXPRESSION")
    try:
        exercise(connection)
        print("Column grant expressions passed")
    finally:
        connection.close()
