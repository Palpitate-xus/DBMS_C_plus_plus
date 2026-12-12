#!/usr/bin/env python3
"""Compare literal assignment, error priority and durable writes in PL/pgSQL."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def create_fixture(wire):
    q = wire.command
    q("CREATE TABLE literal_rows(id int PRIMARY KEY)", "CREATE TABLE")
    q("INSERT INTO literal_rows VALUES (1),(2)", "INSERT 0 2")
    q("CREATE TABLE literal_writes(id int PRIMARY KEY)", "CREATE TABLE")
    q("""CREATE FUNCTION literal_assign(write_id int, mode int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE n int := 8;
        BEGIN
          IF write_id > 0 THEN INSERT INTO literal_writes VALUES (write_id); END IF;
          IF mode = 1 THEN SELECT 'bad' INTO n;
          ELSIF mode = 2 THEN SELECT '2147483648' INTO n;
          ELSIF mode = 3 THEN SELECT NULL INTO STRICT n;
          ELSIF mode = 4 THEN SELECT 'bad' INTO STRICT n FROM literal_rows;
          ELSIF mode = 5 THEN SELECT 'bad' INTO n WHERE false;
          ELSE SELECT '002' INTO n;
          END IF;
          RETURN n;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION literal_text(mode int) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE answer text;
        BEGIN
          IF mode = 1 THEN SELECT 'null' INTO answer;
          ELSIF mode = 2 THEN SELECT '' INTO answer;
          ELSIF mode = 3 THEN RETURN NULL;
          ELSE SELECT 'O''Brien' INTO answer;
          END IF;
          RETURN answer;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION literal_perform() RETURNS bool LANGUAGE plpgsql AS $$
        DECLARE found_rows bool;
        BEGIN
          PERFORM 'O''Brien' FROM literal_rows;
          found_rows := FOUND;
          PERFORM 'missing' FROM literal_rows WHERE id = 0;
          RETURN found_rows AND NOT FOUND;
        END $$""", "CREATE FUNCTION")


def assignment_cases(wire):
    for mode, state in ((1, "22P02"), (2, "22003"), (4, "P0003")):
        wire.query(f"SELECT literal_assign({mode}, {mode}) AS v", tag=None, state=state)
    writes = "SELECT id FROM literal_writes ORDER BY id"
    wire.query(writes, tag="SELECT 0", fields=[("id", 23)])

    for mode in (3, 5):
        wire.query(f"SELECT literal_assign({mode}, {mode}) AS v", rows=[(None,)], fields=[("v", 23)])
    wire.query("SELECT literal_assign(6, 0) AS v", rows=[("2",)], fields=[("v", 23)])
    for mode, expected in ((0, "O'Brien"), (1, "null"), (2, ""), (3, None)):
        wire.query(f"SELECT literal_text({mode}) AS v", rows=[(expected,)], fields=[("v", 25)])
    wire.query("SELECT literal_perform() AS v", rows=[("t",)], fields=[("v", 16)])
    wire.query(writes, tag="SELECT 3", rows=[("3",), ("5",), ("6",)], fields=[("id", 23)])

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SAVEPOINT before_literal_error", "SAVEPOINT", b"T")
    wire.query("SELECT literal_assign(7, 1) AS v", tag=None, state="22P02", ready=b"E")
    wire.command("ROLLBACK TO SAVEPOINT before_literal_error", "ROLLBACK", b"T")
    wire.query("SELECT literal_assign(8, 0) AS v", rows=[("2",)], fields=[("v", 23)], ready=b"T")
    return writes


def main():
    args = set(sys.argv[1:])
    assert args <= {"--reference18", "--extended"}, args
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    try:
        wire = Wire(client, sock, extended="--extended" in args)
        create_fixture(wire)
        writes = assignment_cases(wire)
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query(writes, tag="SELECT 3", rows=[("3",), ("5",), ("6",)], fields=[("id", 23)])
        wire.query("SELECT literal_assign(9, 0) AS v", rows=[("2",)], fields=[("v", 23)])
        wire.query(writes, tag="SELECT 4", rows=[("3",), ("5",), ("6",), ("9",)], fields=[("id", 23)])
        print(f"PL/pgSQL literal assignment passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
