#!/usr/bin/env python3
"""Check durable and unlogged indexes with overlapping filenames after a crash."""

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def populate(w):
    w.command("CREATE UNLOGGED TABLE a(id int PRIMARY KEY, v int)", "CREATE TABLE")
    w.command("CREATE TABLE a_b(id int PRIMARY KEY, v int)", "CREATE TABLE")
    w.command("CREATE INDEX a_b_value ON a_b(v)", "CREATE INDEX")
    w.command("CREATE UNLOGGED TABLE a_b_c(id int PRIMARY KEY, v int)", "CREATE TABLE")
    for i in (1, 2, 3):
        w.command("BEGIN", "BEGIN", b"T")
        for table in ("a", "a_b", "a_b_c"):
            w.command(f"INSERT INTO {table} VALUES ({i},{10*i})", "INSERT 0 1", b"T")
        w.command("COMMIT", "COMMIT")
        if i == 2:
            w.command("CHECKPOINT", "CHECKPOINT")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM a_b WHERE id=1", "DELETE 1", b"T")
    w.command("UPDATE a_b SET v=99 WHERE id=2", "UPDATE 1", b"T")
    w.command("INSERT INTO a_b VALUES (4,40)", "INSERT 0 1", b"T")


def verify(w):
    fields = [("id", 23), ("v", 23)]
    for table in ("a", "a_b_c"):
        w.query(f"SELECT id,v FROM {table}", rows=[], tag="SELECT 0", fields=fields)
        w.command(f"INSERT INTO {table} VALUES (1,10)", "INSERT 0 1")
    w.query("SELECT id,v FROM a_b ORDER BY id", rows=[("1", "10"), ("2", "20"), ("3", "30")],
            tag="SELECT 3", fields=fields)
    w.query("SELECT id,v FROM a_b WHERE id=1", rows=[("1", "10")], fields=fields)
    w.query("SELECT id,v FROM a_b WHERE v=20", rows=[("2", "20")], fields=fields)
    w.query("SELECT id,v FROM a_b WHERE v=99", rows=[], tag="SELECT 0", fields=fields)
    w.query("INSERT INTO a_b VALUES (3,41)", state="23505", tag=None)
    w.command("INSERT INTO a_b VALUES (4,40)", "INSERT 0 1")
    w.query("SELECT id,v FROM a_b WHERE v=40", rows=[("4", "40")], fields=fields)


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        populate(Wire(client, server["sock"]))
        runner.restart_ours_after_crash(server, client)
        verify(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
