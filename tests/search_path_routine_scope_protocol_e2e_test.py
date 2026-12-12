#!/usr/bin/env python3
"""Compare routine search_path assignments at statement and wire boundaries."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def create_fixture(wire):
    q = wire.command
    for schema, amount in (("public", 10), ("path_local", 20), ("path_session", 30)):
        if schema != "public":
            q(f"CREATE SCHEMA {schema}", "CREATE SCHEMA")
        q(f"CREATE TABLE {schema}.scope_prices(amount int)", "CREATE TABLE")
        q(f"INSERT INTO {schema}.scope_prices VALUES ({amount})", "INSERT 0 1")
    q("CREATE TABLE public.scope_audit(id int PRIMARY KEY)", "CREATE TABLE")
    q("""CREATE FUNCTION public.scope_local(audit_id int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE price int;
        BEGIN
          SET LOCAL search_path TO path_local, public;
          SELECT amount INTO price FROM scope_prices;
          IF audit_id > 0 THEN INSERT INTO public.scope_audit VALUES (audit_id); END IF;
          RETURN price;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION public.scope_persistent() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE price int;
        BEGIN
          SET search_path TO path_session, public;
          SET LOCAL search_path TO path_local, public;
          SELECT amount INTO price FROM scope_prices;
          RETURN price;
        END $$""", "CREATE FUNCTION")
    q("""CREATE FUNCTION public.scope_failed(reset_first bool) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE price int;
        BEGIN
          IF reset_first THEN RESET search_path;
          ELSE SET search_path TO path_session, public;
          END IF;
          INSERT INTO public.scope_audit VALUES (999);
          SELECT amount INTO price FROM scope_prices;
          RETURN 1 / (price - price);
        END $$""", "CREATE FUNCTION")


def price(wire, expected, ready=b"I", sql="SELECT amount AS v FROM scope_prices"):
    wire.query(sql, rows=[(str(expected),)], fields=[("v", 23)], ready=ready)


def statement_boundaries(wire):
    q = wire.command
    q("SET search_path TO public", "SET")
    local = "SELECT public.scope_local(1) AS v"
    price(wire, 20, sql=local)
    wire.show("search_path", "public")
    price(wire, 10)
    price(wire, 20, sql="SELECT public.scope_persistent() AS v")
    wire.show("search_path", "path_session, public")
    price(wire, 30)
    wire.query("SELECT public.scope_failed(true) AS v", tag=None, state="22012")
    wire.show("search_path", "path_session, public")
    q("SET search_path TO path_local, public", "SET")
    wire.query("SELECT public.scope_failed(false) AS v", tag=None, state="22012")
    price(wire, 20)
    wire.query("SELECT id FROM public.scope_audit ORDER BY id", rows=[("1",)], fields=[("id", 23)])

    q("SET search_path TO public", "SET")
    standalone = "SET LOCAL search_path TO path_local, public"
    frames = wire.send_statements(standalone)
    notices = [body.split(b"\0") for kind, body in frames if kind == b"N"]
    assert len(notices) == 1 and b"C25P01" in notices[0], (standalone, frames)
    wire.check(standalone, [frame for frame in frames if frame[0] != b"N"], tag="SET")
    price(wire, 10)


def transaction_boundaries(wire):
    q = wire.command
    scope = "SELECT public.scope_local(0) AS v"
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_path", "SAVEPOINT", b"T")
    price(wire, 20, b"T", scope)
    price(wire, 20, b"T")
    q("ROLLBACK TO SAVEPOINT before_path", "ROLLBACK", b"T")
    price(wire, 10, b"T")
    price(wire, 20, b"T", scope)
    q("COMMIT", "COMMIT")
    price(wire, 10)

    read = "SELECT amount AS v FROM scope_prices"
    frames = wire.send_statements(scope, read)
    wire.check("same wire batch sees local path", frames, rows=[("20",), ("20",)],
               fields=[("v", 23), ("v", 23)])
    assert [body for kind, body in frames if kind == b"C"] == [b"SELECT 1\0"] * 2, frames
    price(wire, 10)
    frames = wire.send_statements("SELECT public.scope_persistent() AS v", "SELECT 1/0 AS v", read)
    wire.check("batch abort restores persistent path", frames, rows=[("20",)], tag="SELECT 1", state="22012")
    assert [body for kind, body in frames if kind == b"C"] == [b"SELECT 1\0"], frames
    price(wire, 10)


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
        statement_boundaries(wire)
        transaction_boundaries(wire)
        wire.command("BEGIN", "BEGIN", b"T")
        price(wire, 20, b"T", "SELECT public.scope_local(2) AS v")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        price(wire, 10)
        wire.query("SELECT id FROM public.scope_audit ORDER BY id", rows=[("1",)], fields=[("id", 23)])
        price(wire, 20, sql="SELECT public.scope_local(0) AS v")
        price(wire, 10)
        print(f"Routine search_path scope passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
