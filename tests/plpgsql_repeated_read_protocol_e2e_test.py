#!/usr/bin/env python3
"""Check repeated stored reads with fresh inputs, plans and transaction state."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def repeated_inputs(wire):
    q = wire.command
    q("CREATE TABLE routine_amounts(id int PRIMARY KEY, amount int)", "CREATE TABLE")
    q("INSERT INTO routine_amounts VALUES (1,10),(2,NULL),(3,0),(5,50)", "INSERT 0 4")
    q("""CREATE FUNCTION routine_amount_summary(first_id int, last_id int) RETURNS int
        LANGUAGE plpgsql AS $$
        DECLARE lookup_id int; offset_amount int; picked int; tally int := 0;
        BEGIN
          lookup_id := first_id;
          WHILE lookup_id <= last_id LOOP
            offset_amount := last_id - lookup_id;
            SELECT amount + offset_amount + offset_amount INTO picked FROM routine_amounts WHERE id = lookup_id;
            tally := tally * 10;
            IF NOT FOUND THEN tally := tally + 9;
            ELSIF picked IS NULL THEN tally := tally + 8;
            ELSE tally := tally + (picked - offset_amount * 2) / 10;
            END IF;
            lookup_id := lookup_id + 1;
          END LOOP;
          RETURN tally;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT routine_amount_summary(1,5) AS v, routine_amount_summary(2,4) AS w",
               rows=[("18095", "809")], fields=[("v", 23), ("w", 23)])
    q("""CREATE FUNCTION routine_strict_repeat() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE lookup_id int := 1; picked int;
        BEGIN
          WHILE lookup_id <= 4 LOOP
            SELECT amount INTO STRICT picked FROM routine_amounts WHERE id = lookup_id;
            lookup_id := lookup_id + 1;
          END LOOP;
          RETURN picked;
        END $$""", "CREATE FUNCTION")
    q("BEGIN", "BEGIN", b"T")
    q("SAVEPOINT before_strict_read", "SAVEPOINT", b"T")
    wire.query("SELECT routine_strict_repeat() AS v", tag=None, state="P0002", ready=b"E")
    q("ROLLBACK TO SAVEPOINT before_strict_read", "ROLLBACK", b"T")
    wire.query("SELECT routine_amount_summary(1,1) AS v", rows=[("1",)], fields=[("v", 23)], ready=b"T")
    q("COMMIT", "COMMIT")
    q("""CREATE FUNCTION routine_reentry(depth int) RETURNS int LANGUAGE plpgsql AS $$
        DECLARE child int;
        BEGIN
          SELECT CASE WHEN depth > 0 THEN routine_reentry(depth - 1) ELSE 0 END INTO child;
          RETURN child * 10 + depth;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT routine_reentry(4) AS v, routine_reentry(2) AS w",
               rows=[("1234", "12")], fields=[("v", 23), ("w", 23)])
    q("""CREATE FUNCTION routine_read_around_write() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE picked int; first_amount int;
        BEGIN
          SELECT amount INTO picked FROM routine_amounts WHERE id = 1;
          SELECT amount INTO picked FROM routine_amounts WHERE id = 1;
          first_amount := picked;
          UPDATE routine_amounts SET amount = 31 WHERE id = 1;
          SELECT amount INTO picked FROM routine_amounts WHERE id = 1;
          RETURN first_amount * 100 + picked;
        END $$""", "CREATE FUNCTION")
    q("BEGIN", "BEGIN", b"T")
    wire.query("SELECT routine_read_around_write() AS v", rows=[("1031",)], fields=[("v", 23)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")


def sort_and_projection(wire):
    wire.command("CREATE SEQUENCE routine_calls START WITH 100", "CREATE SEQUENCE")
    wire.command("""CREATE FUNCTION routine_tick(n integer) RETURNS bigint LANGUAGE plpgsql AS $$
        BEGIN RETURN nextval('routine_calls') + n; END $$""", "CREATE FUNCTION")
    source = " FROM (VALUES (1),(2),(3)) AS s(i)"
    # The result of each call exposes both the selected input and the
    # sequence position. The WHERE and LIMIT cases must not call it at all.
    for suffix in (" WHERE false", " LIMIT 0"):
        wire.query("SELECT routine_tick(1) AS val" + suffix, rows=[], tag="SELECT 0", fields=[("val", 20)])
    wire.query("SELECT routine_tick(i) AS val" + source + " LIMIT 1", rows=[("101",)])
    wire.query("SELECT routine_tick(i) AS val" + source + " ORDER BY i DESC LIMIT 1", rows=[("104",)])
    wire.query("SELECT routine_tick(i) AS val" + source + " ORDER BY val DESC LIMIT 1", rows=[("107",)])
    wire.query("SELECT currval('routine_calls')", rows=[("104",)])
    wire.query("SELECT routine_tick(0) AS a, routine_tick(0) AS b ORDER BY b,a", rows=[("105", "106")])
    wire.query("SELECT routine_tick(0) AS a, routine_tick(1) AS a ORDER BY a", state="42702", tag=None)
    wire.query("SELECT routine_tick(1,2) WHERE false", state="42883", tag=None)
    wire.query("SELECT currval('routine_calls')", rows=[("106",)])
    # DISTINCT ON still contributes a sort key without an explicit ORDER BY.
    wire.query("SELECT DISTINCT ON(i) i FROM (VALUES (1),(1),(3)) AS s(i)",
               rows=[("1",), ("3",)], tag="SELECT 2")


def resolution(wire):
    q = wire.command
    for schema, value in (("routine_a", 12), ("routine_b", 27)):
        q(f"CREATE SCHEMA {schema}", "CREATE SCHEMA")
        q(f"CREATE TABLE {schema}.routine_rates(id int PRIMARY KEY, amount int)", "CREATE TABLE")
        q(f"INSERT INTO {schema}.routine_rates VALUES (1,{value})", "INSERT 0 1")
    q("""CREATE FUNCTION routine_route() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE picked int; first_amount int;
        BEGIN
          SET LOCAL search_path TO routine_a, public;
          SELECT amount INTO picked FROM routine_rates WHERE id = 1;
          SELECT amount INTO picked FROM routine_rates WHERE id = 1;
          first_amount := picked;
          SET LOCAL search_path TO routine_b, public;
          SELECT amount INTO picked FROM routine_rates WHERE id = 1;
          RETURN first_amount * 100 + picked;
        END $$""", "CREATE FUNCTION")
    wire.query("SELECT routine_route() AS v", rows=[("1227",)], fields=[("v", 23)])
    q("""CREATE FUNCTION public.routine_replace_table() RETURNS int LANGUAGE plpgsql AS $$
        DECLARE picked int; first_amount int;
        BEGIN
          SELECT amount INTO picked FROM routine_a.routine_rates WHERE id = 1;
          SELECT amount INTO picked FROM routine_a.routine_rates WHERE id = 1;
          first_amount := picked;
          ALTER TABLE routine_a.routine_rates RENAME TO routine_rates_old;
          CREATE TABLE routine_a.routine_rates(id int PRIMARY KEY, other_amount int, amount int);
          INSERT INTO routine_a.routine_rates VALUES (1,91,45);
          SELECT amount INTO picked FROM routine_a.routine_rates WHERE id = 1;
          RETURN first_amount * 100 + picked;
        END $$""", "CREATE FUNCTION")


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
        repeated_inputs(wire)
        sort_and_projection(wire)
        resolution(wire)
        wire.command("BEGIN", "BEGIN", b"T")
        wire.command("SAVEPOINT before_catalog_change", "SAVEPOINT", b"T")
        replace = "SELECT public.routine_replace_table() AS v"
        wire.query(replace, rows=[("1245",)], fields=[("v", 23)], ready=b"T")
        wire.command("ROLLBACK TO SAVEPOINT before_catalog_change", "ROLLBACK", b"T")
        wire.query(replace, rows=[("1245",)], fields=[("v", 23)], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query("SELECT amount FROM routine_a.routine_rates", rows=[("12",)], fields=[("amount", 23)])
        wire.query("SELECT routine_amount_summary(1,5) AS v", rows=[("18095",)], fields=[("v", 23)])
        wire.query(replace, rows=[("1245",)], fields=[("v", 23)])
        wire.query("SELECT amount FROM routine_a.routine_rates", rows=[("45",)], fields=[("amount", 23)])
        print(f"Repeated PL/pgSQL reads passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
