"""Check PostgreSQL integer bitwise values, result widths and parameter inference."""
import socket
import sys
from contextlib import closing

from session_setting_functions_protocol_e2e_test import Wire, runner


def exercise(client, sock):
    wire = Wire(client, sock)

    def rows(messages, expected, tag):
        assert not any(kind == b"E" for kind, _ in messages), messages
        assert client.data_row_values(messages) == expected, messages
        assert messages[-2:] == [(b"C", tag.encode() + b"\0"), (b"Z", b"I")], messages

    def failure(messages, expected, ready=b"I"):
        errors = [client.diagnostic_fields(data)[b"C"] for kind, data in messages if kind == b"E"]
        assert errors == [expected.encode()] and messages[-1] == (b"Z", ready), messages

    for expression, oid, size, result in [
        ("1 & 3", 23, 4, 1), ("1::smallint | 32768::bigint", 20, 8, 32769),
        ("(-1)::bigint # 1", 20, 8, -2), ("32767::smallint << 1", 21, 2, -2),
        ("(-3)::bigint >> 1", 20, 8, -2), ("~ (-9223372036854775808)::bigint", 20, 8, 9223372036854775807),
        ("~ 1 + 2", 23, 4, -4), ("NULL::smallint & 1::bigint", 20, 8, None),
        ("35::integer & '7'", 23, 4, 3),
    ]:
        sql = "SELECT " + expression + " AS mask"
        for fmt in (None, 0, 1):
            messages = (wire.send_statements(sql) if fmt is None else
                        wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                                      wire.describe_portal() + wire.execute() + wire.packet(b"S")))
            value = None if result is None else (result.to_bytes(size, "big", signed=True)
                                                if fmt == 1 else str(result).encode())
            rows(messages, [[value]], "SELECT 1")
            field, = client.row_description_fields(messages)
            assert (field[0], field[3], field[4], field[6]) == (b"mask", oid, size, fmt or 0)

    for sql, state in [("SELECT 1 << 1::bigint", "42883"), ("SELECT ~ NULL", "42725"),
                       ("SELECT 1::smallint & '99999'", "22003"), ("SELECT 1 & 'bad'", "22P02")]:
        failure(wire.send_statements(sql), state)
        messages = wire.exchange(wire.parse(sql) + wire.bind() + wire.execute() + wire.packet(b"S"))
        assert [kind for kind, _ in messages] == [b"E", b"Z"], messages
        failure(messages, state)

    for sql, oid, arg, result in [("SELECT $1 & 7::smallint", 21, 5, 5),
                                 ("SELECT 1::bigint << $1", 23, 40, 1 << 40)]:
        described = wire.exchange(wire.parse(sql) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
        assert [data for kind, data in described if kind == b"t"] == [b"\x00\x01" + oid.to_bytes(4, "big")]
        for binary in (False, True):
            value = arg.to_bytes(2 if oid == 21 else 4, "big", signed=True) if binary else str(arg).encode()
            messages = wire.exchange(wire.bind(arguments=[value], input_formats=[int(binary)]) +
                                     wire.execute() + wire.packet(b"S"))
            rows(messages, [[str(result).encode()]], "SELECT 1")
        wire.exchange(wire.packet(b"C", b"S\0") + wire.packet(b"S"))

    wire.command("CREATE TABLE mask_users(id int PRIMARY KEY, flags smallint)", "CREATE TABLE")
    wire.command("INSERT INTO mask_users VALUES(1,1),(2,4),(3,NULL)", "INSERT 0 3")
    rows(wire.send_statements("SELECT id FROM mask_users WHERE (flags & 4)=4 ORDER BY id"), [[b"2"]], "SELECT 1")
    rows(wire.send_statements("UPDATE mask_users SET flags=flags | 4 WHERE id=1 RETURNING flags"),
         [[b"5"]], "UPDATE 1")
    rows(wire.send_statements("SELECT id,flags # 1 AS toggled FROM mask_users ORDER BY id"),
         [[b"1", b"4"], [b"2", b"5"], [b"3", None]], "SELECT 3")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SAVEPOINT keep", "SAVEPOINT", b"T")
    failure(wire.send_statements("UPDATE mask_users SET flags=flags & 'x' WHERE id=1"), "22P02", b"E")
    wire.command("ROLLBACK TO keep", "ROLLBACK", b"T")
    wire.command("COMMIT", "COMMIT")
    rows(wire.send_statements("SELECT flags FROM mask_users WHERE id=1"), [[b"5"]], "SELECT 1")
    sql = "SELECT bit_and(flags) AS both,bit_or(flags) AS either,bit_xor(flags) AS toggled FROM mask_users"
    messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                             wire.execute() + wire.packet(b"S"))
    rows(messages, [[n.to_bytes(2, "big") for n in (4, 5, 1)]], "SELECT 1")
    assert [(f[3], f[6]) for f in client.row_description_fields(messages)] == [(21, 1)] * 3
    rows(wire.send_statements("SELECT id,bit_xor(flags) FROM mask_users GROUP BY id ORDER BY id"),
         [[b"1", b"5"], [b"2", b"4"], [b"3", None]], "SELECT 3")
    rows(wire.send_statements("SELECT bit_or(flags) FROM mask_users WHERE id=9"), [[None]], "SELECT 1")
    wire.command("INSERT INTO mask_users VALUES(4,5)", "INSERT 0 1")
    sql = ("SELECT bit_xor(DISTINCT flags ORDER BY flags) AS unique_flags, "
           "bit_or(flags ORDER BY flags) AS combined FROM mask_users")
    rows(wire.send_statements(sql), [[b"1", b"5"]], "SELECT 1")
    sql = ("SELECT flags, bit_or(flags & 3) AS low_bits FROM mask_users "
           "GROUP BY flags ORDER BY flags NULLS LAST")
    rows(wire.send_statements(sql), [[b"4", b"0"], [b"5", b"1"], [None, None]], "SELECT 3")
    wire.command("DROP TABLE mask_users", "DROP TABLE")

    wire.command("CREATE TABLE order_flags(grp int, id int, flags smallint)", "CREATE TABLE")
    wire.command("INSERT INTO order_flags VALUES(1,1,3),(1,2,5),(2,3,NULL)", "INSERT 0 3")
    wire.command("CREATE SEQUENCE flag_checks", "CREATE SEQUENCE")
    sql = ("SELECT grp,bit_or(flags ORDER BY nextval('flag_checks') DESC,nextval('flag_checks') NULLS FIRST) AS result "
           "FROM order_flags GROUP BY grp ORDER BY grp")
    for fmt in (None, 0, 1):
        wire.command("ALTER SEQUENCE flag_checks RESTART WITH 1", "ALTER SEQUENCE")
        messages = (wire.send_statements(sql) if fmt is None else
                    wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) + wire.describe_portal() +
                                  wire.execute() + wire.packet(b"S")))
        expected = ([[b"1", b"7"], [b"2", None]] if fmt != 1 else
                    [[(1).to_bytes(4, "big"), (7).to_bytes(2, "big")], [(2).to_bytes(4, "big"), None]])
        rows(messages, expected, "SELECT 2")
        assert [(f[3], f[6]) for f in client.row_description_fields(messages)] == [(23, fmt or 0), (21, fmt or 0)]
        rows(wire.send_statements("SELECT currval('flag_checks')"), [[b"3"]], "SELECT 1")
    sql = "SELECT grp,bit_xor(flags ORDER BY 1/(id-3)) FROM order_flags GROUP BY grp ORDER BY grp"
    failure(wire.send_statements(sql), "22012")
    failure(wire.send_statements(sql.replace(" ORDER BY grp", " HAVING count(*) > 10 ORDER BY grp")), "22012")
    failure(wire.send_statements(sql.replace("1/(id-3)", "(SELECT 1/(order_flags.id-3))")), "22012")
    filtered = sql.replace(" FROM ", " FILTER (WHERE id<>3) FROM ")
    rows(wire.send_statements(filtered), [[b"1", b"6"], [b"2", None]], "SELECT 2")
    rows(wire.send_statements(sql + " LIMIT 0"), [], "SELECT 0")
    failure(wire.send_statements(sql.replace("1/(id-3)", "1/0") + " LIMIT 0"), "22012")
    wire.command("ALTER SEQUENCE flag_checks RESTART WITH 1", "ALTER SEQUENCE")
    sql = ("SELECT grp,bit_xor(nextval('flag_checks')::int ORDER BY flags),"
           "bit_or(nextval('flag_checks')::int ORDER BY id) FROM order_flags GROUP BY grp ORDER BY grp")
    rows(wire.send_statements(sql), [[b"1", b"2", b"6"], [b"2", b"5", b"6"]], "SELECT 2")
    rows(wire.send_statements("SELECT currval('flag_checks')"), [[b"6"]], "SELECT 1")
    wire.command("DROP SEQUENCE flag_checks", "DROP SEQUENCE")
    wire.command("DROP TABLE order_flags", "DROP TABLE")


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
    print("[integer bitwise operators] passed")


if __name__ == "__main__":
    main()
