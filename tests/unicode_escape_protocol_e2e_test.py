"""PostgreSQL UTF-8 escape strings and Unicode-quoted SQL tokens."""
import socket
import sys
from contextlib import closing

from session_setting_functions_protocol_e2e_test import Wire, runner


def exercise(client, sock):
    wire = Wire(client, sock)

    def extended(sql, fmt=0, args=(), oids=()):
        return wire.exchange(wire.parse(sql, oids=oids) + wire.bind(arguments=args, result_format=fmt)
                             + wire.describe_portal() + wire.execute() + wire.packet(b"S"))

    def rows(messages, expected, tag):
        assert not any(kind == b"E" for kind, _ in messages), messages
        assert client.data_row_values(messages) == expected, messages
        assert messages[-2:] == [(b"C", tag.encode() + b"\0"), (b"Z", b"I")], messages

    def error(messages, state, ready=b"I"):
        assert [kind for kind, _ in messages] == [b"E", b"Z"], messages
        assert client.diagnostic_fields(messages[0][1])[b"C"] == state.encode(), messages
        assert messages[-1][1] == ready, messages

    for expression, value in [
        (r"E'\u96ea\U0001f600'", "雪😀"),
        (r"E'\uD83D\U0000DE00'", "😀"),
        (r"E'\xf0'" + "\n" + r"'\237\x98\x80'", "😀"),
        (r"U&'!96ea!+01f600!!' UESCAPE '!'", "雪😀!"),
        (r"U&'!D83D'" + "\n" + r"'!DE00' /* space */ UESCAPE E'\x21'", "😀"),
        (r"U&'\00'" + "\n" + r"'27; $9'", "'; $9"),
        (r"U&'!0041' UESCAPE $q$!$q$", "A"),
        (r"U&'it''s\\ok'", "it's\\ok"),
    ]:
        sql = "SELECT " + expression + r' AS U&"\6807\9898"'
        for fmt, messages in [(0, wire.send_statements(sql)), (0, extended(sql)), (1, extended(sql, 1))]:
            rows(messages, [[value.encode()]], "SELECT 1")
            field, = client.row_description_fields(messages)
            assert (field[0], field[3], field[6]) == ("标题".encode(), 25, fmt), field

    for expression, state in [
        (r"E'\uD800'", "42601"), (r"E'\ud800'" + "\n" + r"'\udc00'", "42601"),
        (r"E'\u0000'", "42601"), (r"E'\U00110000'", "42601"),
        (r"E'\uD800\u12'", "22025"), (r"E'\u12'", "22025"), (r"E'\u12", "22025"),
        (r"E'\400'", "22021"), (r"E'\xc0\x80'", "22021"), (r"E'\xf4\x90\x80\x80'", "22021"),
        (r"U&'\de00'", "42601"), (r"U&'\+110000'", "42601"),
        (r"U&'\123'", "42601"), (r"U&'a' UESCAPE '+'", "42601"), ('U&""', "42601"),
    ]:
        sql = "SELECT " + expression
        error(wire.send_statements("SELECT 1; " + sql), state)
        error(extended(sql), state)

    sql = r"SELECT U&'!0027; $2' UESCAPE '!' AS note, $1::text AS arg"
    rows(extended(sql, 1, [b"bound"], [25]), [[b"'; $2", b"bound"]], "SELECT 1")
    wire.command("PREPARE unicode_arg(text) AS " + sql, "PREPARE")
    rows(wire.send_statements(r"EXECUTE unicode_arg(E'\uD83D\uDE00')"),
         [[b"'; $2", "😀".encode()]], "SELECT 1")
    wire.command("DEALLOCATE unicode_arg", "DEALLOCATE")

    wire.command(r"CREATE TABLE escape_notes(id int PRIMARY KEY, note text DEFAULT U&'\96ea')",
                 "CREATE TABLE")
    rows(wire.send_statements("INSERT INTO escape_notes(id) VALUES (1) RETURNING note"),
         [["雪".encode()]], "INSERT 0 1")
    rows(wire.send_statements(r"UPDATE escape_notes SET note=E'\uD83D\uDE00' WHERE note=U&'\96ea' RETURNING note"),
         [["😀".encode()]], "UPDATE 1")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SAVEPOINT clean", "SAVEPOINT", b"T")
    error(wire.send_statements(r"INSERT INTO escape_notes VALUES (2,E'\xff')"), "22021", b"E")
    error(extended(r"SELECT E'\u0'"), "22025", b"E")
    error(wire.send_statements("SELECT 1"), "25P02", b"E")
    wire.command("ROLLBACK TO clean", "ROLLBACK", b"T")
    wire.command("COMMIT", "COMMIT")
    rows(wire.send_statements("SELECT id,note FROM escape_notes"), [[b"1", "😀".encode()]], "SELECT 1")
    wire.command(r'CREATE TABLE named_escape(id int, U&"\540d" text)', "CREATE TABLE")
    rows(wire.send_statements(r'''INSERT INTO named_escape (id,U&"!540d" UESCAPE '!') VALUES(1,U&'\4e2d') RETURNING U&"\540d"'''),
         [["中".encode()]], "INSERT 0 1")
    wire.command("DROP TABLE named_escape", "DROP TABLE")
    wire.command("DROP TABLE escape_notes", "DROP TABLE")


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
    print("[Unicode SQL escapes] passed")


if __name__ == "__main__":
    main()
