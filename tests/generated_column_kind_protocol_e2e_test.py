"""Check when a generated value is computed and which types DDL accepts."""
from session_setting_functions_protocol_e2e_test import Wire, runner
import socket
import sys


def check(client, sock):
    wire = Wire(client, sock)
    wire.command("BEGIN", "BEGIN", b"T")

    def command(sql, tag):
        wire.command(sql, tag, b"T")

    def error(sql, state):
        command("SAVEPOINT expected_error", "SAVEPOINT")
        wire.query(sql, tag=None, state=state, ready=b"E")
        wire.command("ROLLBACK TO expected_error", "ROLLBACK", b"T")
        command("RELEASE expected_error", "RELEASE")

    def rows(sql, fields, expected):
        for fmt in (None, 0, 1):
            if fmt is None:
                messages = wire.send_statements(sql)
            else:
                messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            assert [(f[0].decode(), f[3], f[6]) for f in client.row_description_fields(messages)] == [
                (name, oid, fmt or 0) for name, oid in fields], (sql, messages)
            encoded = [[v.to_bytes(4, 'big', signed=True) if oid == 23 and fmt == 1 else str(v).encode()
                        for (_, oid), v in zip(fields, row)] for row in expected]
            assert client.data_row_values(messages) == encoded, (sql, messages)
            assert messages[-2:] == [(b"C", f"SELECT {len(expected)}\0".encode()), (b"Z", b"T")]

    command("CREATE DOMAIN gen_test_hours AS integer", "CREATE DOMAIN")
    command("CREATE TABLE gen_test_hours_log (id int, hours int, "
            "rate int GENERATED ALWAYS AS (60/hours), "
            "minutes int GENERATED ALWAYS AS (hours*60) STORED)", "CREATE TABLE")
    command("INSERT INTO gen_test_hours_log(id,hours) VALUES(1,0),(2,3)", "INSERT 0 2")
    command("ALTER TABLE gen_test_hours_log ADD COLUMN doubled int GENERATED ALWAYS AS (hours*2)",
            "ALTER TABLE")
    rows("SELECT attname::text AS col,attgenerated::text AS kind FROM pg_attribute "
         "WHERE attrelid='gen_test_hours_log'::regclass AND attname IN ('rate','minutes','doubled') "
         "ORDER BY attnum", [('col', 25), ('kind', 25)],
         [('rate', 'v'), ('minutes', 's'), ('doubled', 'v')])
    rows("SELECT minutes,doubled FROM gen_test_hours_log ORDER BY id",
         [('minutes', 23), ('doubled', 23)], [(0, 0), (180, 6)])
    command("ALTER TABLE gen_test_hours_log ADD COLUMN shifts int[] GENERATED ALWAYS AS (ARRAY[id,hours])",
            "ALTER TABLE")
    rows("SELECT shifts::text AS shifts FROM gen_test_hours_log ORDER BY id",
         [('shifts', 25)], [('{1,0}',), ('{2,3}',)])
    error("ALTER TABLE gen_test_hours_log ADD COLUMN temporary_array text[],"
          "ADD COLUMN invalid gen_test_hours GENERATED ALWAYS AS (id)", "0A000")
    rows("SELECT attname::text AS col FROM pg_attribute WHERE attrelid='gen_test_hours_log'::regclass "
         "AND attname IN ('temporary_array','invalid') AND NOT attisdropped", [('col', 25)], [])
    error("SELECT rate FROM gen_test_hours_log WHERE id=1", "22012")
    rows("SELECT rate FROM gen_test_hours_log WHERE id=2", [('rate', 23)], [(20,)])
    command("CREATE TABLE gen_test_checked(id int PRIMARY KEY, hours int, "
            "rate int GENERATED ALWAYS AS (60/hours), CHECK (rate < 40))", "CREATE TABLE")
    command("INSERT INTO gen_test_checked(id,hours) VALUES(1,2)", "INSERT 0 1")
    error("INSERT INTO gen_test_checked(id,hours) VALUES(2,3),(3,1)", "23514")
    error("INSERT INTO gen_test_checked(id,hours) VALUES(2,0)", "22012")
    rows("SELECT id,rate FROM gen_test_checked ORDER BY id", [('id', 23), ('rate', 23)], [(1, 30)])
    command("CREATE TABLE gen_test_required(hours int, "
            "rate int GENERATED ALWAYS AS (60/hours) NOT NULL)", "CREATE TABLE")
    error("INSERT INTO gen_test_required(hours) VALUES(NULL)", "23502")
    error("INSERT INTO gen_test_required(hours) VALUES(0)", "22012")
    for kind in ("", " VIRTUAL"):
        definition = f"v gen_test_hours GENERATED ALWAYS AS (id){kind}"
        error(f"CREATE TABLE gen_test_invalid(id int,{definition})", "0A000")
        error(f"ALTER TABLE gen_test_hours_log ADD COLUMN {definition}", "0A000")
    error("ALTER TABLE gen_test_hours_log ALTER COLUMN rate TYPE gen_test_hours", "0A000")
    command("CREATE TABLE gen_test_stored(id int,v gen_test_hours GENERATED ALWAYS AS (id) STORED)",
            "CREATE TABLE")
    command("INSERT INTO gen_test_stored(id) VALUES(9)", "INSERT 0 1")
    rows("SELECT v::integer AS hours FROM gen_test_stored", [('hours', 23)], [(9,)])
    wire.command("ROLLBACK", "ROLLBACK")


def main():
    client = runner.load_protocol_client()
    if sys.argv[1:] == ["--reference18"]:
        host, port, user, database, password = runner._reference_connection_settings()
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as sock:
            client.startup_reference(sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
            check(client, sock)
    else:
        server = runner.start_ours(client)
        try:
            check(client, server['sock'])
        finally:
            runner.stop_ours(server)
    print("[GENERATED COLUMN KIND] passed")


if __name__ == "__main__":
    main()
