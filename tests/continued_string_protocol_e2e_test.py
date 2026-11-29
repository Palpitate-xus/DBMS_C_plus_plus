"""SQL string continuation in queries, writes, publication options and bound parameters."""
import socket
import sys
from contextlib import closing

from session_setting_functions_protocol_e2e_test import Wire, runner


def exercise(client, sock):
    wire = Wire(client, sock)

    def rows(messages, expected, tag, ready=b"I"):
        assert all(kind != b"E" for kind, _ in messages), messages
        assert client.data_row_values(messages) == expected, messages
        assert messages[-2:] == [(b"C", tag.encode() + b"\0"), (b"Z", ready)], messages

    def syntax_error(messages, ready=b"I"):
        assert [kind for kind, _ in messages] == [b"E", b"Z"], messages
        assert client.diagnostic_fields(messages[0][1])[b"C"] == b"42601", messages
        assert messages[-1][1] == ready

    def extended(sql, args=(), oids=(), fmt=0):
        return wire.exchange(wire.parse(sql, oids=oids) + wire.bind(arguments=args, result_format=fmt)
                             + wire.describe_portal() + wire.execute() + wire.packet(b"S"))

    literals = [
        ("'in' -- first line\r\n'sert'", "insert"),
        ("'雪'\r''\n'山'", "雪山"),
        ("'O'''\n'Connor'", "O'Connor"),
        (r"E'a\t'" + "\n" + r"'b\n'", "a\tb\n"),
        ("E'line\\\nbreak'\n'end'", "line\nbreakend"),
        (r"E'\1'" + "\n'23'", "\x0123"),
        (r"E'\x1'" + "\n'ab'", "\x01ab"),
        (r"'a\'" + "\n" + r"'\t'", "a\\\\t"),
        ("E'a'\n" + r"'b\';c'", "ab';c"),
        ("'/* data */'\n'-- more'", "/* data */-- more"),
    ]
    for expression, value in literals:
        sql = "SELECT " + expression + " AS label"
        for messages in (wire.send_statements(sql), extended(sql), extended(sql, fmt=1)):
            rows(messages, [[value.encode()]], "SELECT 1")
            field, = client.row_description_fields(messages)
            assert field[0] == b"label" and field[3] == 25, field

    for expression in ("'a' 'b'", "'a'\n/* note */'b'", "$q$a$q$\n'b'",
                       "'a'\nE'b'", "'a'\n$q$b$q$", "'a'\n'unfinished"):
        sql = "SELECT " + expression + " AS label"
        syntax_error(wire.send_statements(sql))
        syntax_error(wire.exchange(wire.parse(sql) + wire.packet(b"S")))

    for bad in ("SELECT 'order' 2", "SELECT 1 'label'", "SELECT 1 AS 2"):
        syntax_error(wire.send_statements("SELECT 9; " + bad))
        syntax_error(wire.exchange(wire.parse(bad) + wire.packet(b"S")))

    # The escaped quote, semicolon and $17 all belong to the data. Only the
    # parameter following the comma may be counted or substituted at Bind.
    text = "E'near '\n" + r"'it\'s; $17'"
    sql = "SELECT " + text + " AS label, $1::text AS arg"
    rows(extended(sql, [b"bound"], [25]), [[b"near it's; $17", b"bound"]], "SELECT 1")
    batch = wire.send_statements("SELECT " + text + " AS label; SELECT 9 AS n")
    assert client.data_row_values(batch) == [[b"near it's; $17"], [b"9"]], batch
    assert [data for kind, data in batch if kind == b"C"] == [b"SELECT 1\0"] * 2

    wire.command("PREPARE line_arg(text) AS " + sql, "PREPARE")
    rows(wire.send_statements("EXECUTE line_arg(E'pre'\n'pared, ok')"),
         [[b"near it's; $17", b"prepared, ok"]], "SELECT 1")
    wire.command("DEALLOCATE line_arg", "DEALLOCATE")
    sql = """SELECT ('待'
'发货') "订单状态", (2 + 3) total"""
    for messages in (wire.send_statements(sql), extended(sql)):
        rows(messages, [["待发货".encode(), b"5"]], "SELECT 1")
        assert [(f[0], f[3]) for f in client.row_description_fields(messages)] == [
            ("订单状态".encode(), 25), (b"total", 23)]
    sql = "SELECT 2+3 total, 'op'\n'en' label, 2 AS z"
    for messages in (wire.send_statements(sql), extended(sql)):
        rows(messages, [[b"5", b"open", b"2"]], "SELECT 1")
        assert [f[0] for f in client.row_description_fields(messages)] == [b"total", b"label", b"z"]
    for prefix, digits, expected in (("B", "10", "1010"), ("X", "10", "0001000000010000")):
        query = f"SELECT {prefix}'{digits}'\n'{digits}' AS bits"
        messages = wire.send_statements(query)
        rows(messages, [[expected.encode()]], "SELECT 1")
        assert client.row_description_fields(messages)[0][3] == 1560

    wire.command("CREATE TABLE line_notes(id int PRIMARY KEY, note text)", "CREATE TABLE")
    rows(wire.send_statements("INSERT INTO line_notes VALUES (1,'ori'\n'ginal') RETURNING note"),
         [[b"original"]], "INSERT 0 1")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SAVEPOINT keep_note", "SAVEPOINT", b"T")
    syntax_error(wire.send_statements("UPDATE line_notes SET note='wrong' 'value'"), b"E")
    wire.command("ROLLBACK TO SAVEPOINT keep_note", "ROLLBACK", b"T")
    wire.command("UPDATE line_notes SET note='chan'\r\n'ged' WHERE id=1", "UPDATE 1", b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    rows(wire.send_statements("SELECT note FROM line_notes WHERE id=1"), [[b"original"]], "SELECT 1")
    wire.command("CREATE TABLE line_default(id int PRIMARY KEY, note text DEFAULT '开'\n'始')",
                 "CREATE TABLE")
    rows(wire.send_statements("INSERT INTO line_default(id) VALUES (1) RETURNING note"),
         [["开始".encode()]], "INSERT 0 1")
    rows(wire.send_statements("INSERT INTO line_default SELECT 2,'en'\n'd' RETURNING note"),
         [[b"end"]], "INSERT 0 1")
    rows(wire.send_statements("SELECT id FROM line_default WHERE note='开'\n'始'"),
         [[b"1"]], "SELECT 1")
    wire.command("CREATE VIEW line_view AS SELECT '待'\n'发货' AS note", "CREATE VIEW")
    rows(wire.send_statements("SELECT note FROM line_view"), [["待发货".encode()]], "SELECT 1")
    wire.command("CREATE PUBLICATION line_events FOR TABLE line_notes WITH (publish='in'\n'sert')",
                 "CREATE PUBLICATION")
    wire.command("ALTER PUBLICATION line_events SET (publish='up' -- continue\n'date, delete')",
                 "ALTER PUBLICATION")
    syntax_error(wire.send_statements("ALTER PUBLICATION line_events SET (publish='de' 'lete')"))
    wire.command("DROP PUBLICATION line_events", "DROP PUBLICATION")
    wire.command("DROP VIEW line_view", "DROP VIEW")
    wire.command("DROP TABLE line_default", "DROP TABLE")
    wire.command("DROP TABLE line_notes", "DROP TABLE")


def main():
    client = runner.load_protocol_client()
    if "--reference" in sys.argv[1:]:
        host, port, user, database, password = runner._reference_connection_settings()
        with closing(socket.create_connection((host, port), timeout=30)) as sock:
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
            exercise(client, sock)
    else:
        server = runner.start_ours(client)
        try:
            exercise(client, server["sock"])
        finally:
            runner.stop_ours(server)
    print("[continued SQL strings] passed")


if __name__ == "__main__":
    main()
