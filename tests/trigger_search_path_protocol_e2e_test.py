#!/usr/bin/env python3
"""Trigger lookup follows the active schema and retains its choice after RESET."""

import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, wire, server):
    command = wire.command
    command('CREATE SCHEMA "App.Role"', "CREATE SCHEMA")
    command("CREATE TABLE public.hits(id int, label text)", "CREATE TABLE")
    command("CREATE TABLE public.source(id int)", "CREATE TABLE")
    for schema, label in [("public", "outer"), ('"App.Role"', "inner")]:
        command(f"""CREATE FUNCTION {schema}.record_hit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN INSERT INTO public.hits VALUES (NEW.id, '{label}'); RETURN NEW; END $$""", "CREATE FUNCTION")
    command('SET search_path = "App.Role", public', "SET")
    command("CREATE TRIGGER capture AFTER INSERT ON public.source FOR EACH ROW "
            "EXECUTE FUNCTION record_hit()", "CREATE TRIGGER")
    command("RESET search_path", "RESET")
    command("INSERT INTO public.source VALUES (1),(2)", "INSERT 0 2")
    command("SET search_path = public", "SET")
    command("INSERT INTO public.source VALUES (3)", "INSERT 0 1")
    if server:
        runner.restart_ours_after_crash(server, client)
        wire.sock = server["sock"]
    command("INSERT INTO public.source VALUES (4)", "INSERT 0 1")
    wire.query("SELECT id, label FROM public.hits ORDER BY id", tag="SELECT 4",
               fields=[("id", 23), ("label", 25)], rows=[(str(i), "inner") for i in range(1, 5)])

    if not server:
        return
    # The local SQL-action and scalar-function trigger forms are extensions.
    # Exercise both spellings of the same join view, without aliasing the
    # base table of the same name in public.
    command("CREATE TABLE public.guard_view(id int PRIMARY KEY, label text)", "CREATE TABLE")
    command("INSERT INTO public.guard_view VALUES(1,'protected')", "INSERT 0 1")
    command('SET search_path = "App.Role", public', "SET")
    command("CREATE TABLE target(id int PRIMARY KEY, label text)", "CREATE TABLE")
    command("INSERT INTO target VALUES(1,'A'), (2,'B'), (3,'C'), (4,'D')", "INSERT 0 4")
    command("CREATE VIEW guard_view AS SELECT t.id, t.label FROM target t JOIN public.source s "
            "ON t.id = s.id", "CREATE VIEW")
    command("CREATE TRIGGER rename INSTEAD OF UPDATE ON guard_view FOR EACH ROW "
            "UPDATE target SET label = NEW.label WHERE id = OLD.id", "CREATE TRIGGER")
    command("CREATE TRIGGER erase INSTEAD OF DELETE ON guard_view FOR EACH ROW "
            "DELETE FROM target WHERE id = OLD.id", "CREATE TRIGGER")
    command("UPDATE guard_view SET label='First' WHERE id=1", "UPDATE 1")
    command("""UPDATE "App.Role".guard_view AS v SET label='Second' WHERE v.id=2""", "UPDATE 1")
    command("DELETE FROM guard_view AS v WHERE v.label='C'", "DELETE 1")
    command("""DELETE FROM "App.Role".guard_view WHERE id=4""", "DELETE 1")
    wire.query("SELECT id,label FROM target ORDER BY id", tag="SELECT 2", rows=[("1", "First"), ("2", "Second")])
    wire.query("SELECT id,label FROM public.guard_view", rows=[("1", "protected")])
    command("CREATE FUNCTION mark(msg text, k int) RETURNS int LANGUAGE plpgsql AS "
            "$$ BEGIN INSERT INTO public.hits VALUES (k, msg); RETURN 1; END $$", "CREATE FUNCTION")
    command("CREATE TRIGGER quoted_args INSTEAD OF INSERT ON guard_view FOR EACH ROW "
            "EXECUTE FUNCTION mark('it''s, here', 8)", "CREATE TRIGGER")
    command("INSERT INTO guard_view (id,label) VALUES (5,'unused')", "INSERT 0 1")
    wire.query("SELECT label FROM public.hits WHERE id=8", rows=[("it's, here",)])


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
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
        exercise(client, Wire(client, sock), server)
        print(f"Trigger schema lookup checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
