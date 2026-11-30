#!/usr/bin/env python3
"""TRUNCATE command tags, lock timeouts and rollback of a group of tables."""

import importlib.util
from functools import partial
from pathlib import Path
import socket

from unique_update_batch_protocol_e2e_test import check_query


def check_locked_group(client, runner, server):
    owner = partial(check_query, client, runner, server["sock"])
    for table, value in (("books", 5), ("orders", 9)):
        owner(f"CREATE TABLE {table}(id int PRIMARY KEY)", "CREATE TABLE")
        owner(f"INSERT INTO {table} VALUES({value})", "INSERT 0 1")
    with socket.create_connection(("127.0.0.1", server["port"]), timeout=15) as sock:
        client.startup(sock, "alice", "info")
        peer = partial(check_query, client, runner, sock)
        peer("SET lock_timeout='120ms'", "SET")
        owner("BEGIN", "BEGIN", ready=b"T")
        owner("LOCK TABLE orders IN ACCESS EXCLUSIVE MODE", "LOCK TABLE", ready=b"T")
        owner("PREPARE TRANSACTION 'keep_orders'", "PREPARE TRANSACTION")
        for targets in ("orders", "books,orders"):
            peer("TRUNCATE " + targets, state="55P03")
            peer("SELECT id FROM books", "SELECT 1", [["5"]])
        peer("BEGIN", "BEGIN", ready=b"T")
        peer("INSERT INTO books VALUES(6)", "INSERT 0 1", ready=b"T")
        peer("SAVEPOINT before_clear", "SAVEPOINT", ready=b"T")
        peer("TRUNCATE books,orders", state="55P03", ready=b"E")
        peer("ROLLBACK TO SAVEPOINT before_clear", "ROLLBACK", ready=b"T")
        peer("COMMIT", "COMMIT")
        owner("COMMIT PREPARED 'keep_orders'", "COMMIT PREPARED")
        owner("SELECT id FROM books ORDER BY id", "SELECT 2", [["5"], ["6"]])
        owner("SELECT id FROM orders", "SELECT 1", [["9"]])
        peer("BEGIN", "BEGIN", ready=b"T")
        peer("TRUNCATE books,orders", "TRUNCATE TABLE", ready=b"T")
        for table in ("books", "orders"):
            peer("SELECT id FROM " + table, "SELECT 0", [], ready=b"T")
        peer("ROLLBACK", "ROLLBACK")
        owner("SELECT id FROM books ORDER BY id", "SELECT 2", [["5"], ["6"]])
        owner("SELECT id FROM orders", "SELECT 1", [["9"]])


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "truncate_tag_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, tag = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return rows, tag

    try:
        query("CREATE TABLE truncate_tag_a(id INT);")
        query("CREATE TABLE truncate_tag_b(id INT);")
        for sql in ["TRUNCATE truncate_tag_a;", "truncate truncate_tag_a;",
                    "TRUNCATE TABLE truncate_tag_a;",
                    "TRUNCATE truncate_tag_a,truncate_tag_b;",
                    "TRUNCATE truncate_tag_a RESTART IDENTITY;"]:
            query("INSERT INTO truncate_tag_a VALUES(1);")
            rows, tag = query(sql)
            assert rows == [] and tag == "TRUNCATE TABLE", (sql, rows, tag)
            assert query("SELECT count(*) FROM truncate_tag_a;")[0] == [["0"]]
        check_locked_group(client, runner, server)
        print("[TRUNCATE COMMAND TAG PROTOCOL E2E] tags, lock timeouts and rollback passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
