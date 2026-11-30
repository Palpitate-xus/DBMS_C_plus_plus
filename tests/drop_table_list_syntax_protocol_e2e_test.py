#!/usr/bin/env python3
"""Malformed DROP lists must report syntax errors without removing targets."""

import importlib.util
import socket
from functools import partial
from pathlib import Path

from unique_update_batch_protocol_e2e_test import check_query


def check_inherited_drop(client, runner, server):
    owner = partial(check_query, client, runner, server["sock"])
    owner("CREATE TABLE invoices(id int)", "CREATE TABLE")
    owner("CREATE TABLE invoice_archive() INHERITS(invoices)", "CREATE TABLE")
    owner("INSERT INTO invoice_archive VALUES(17)", "INSERT 0 1")
    owner("BEGIN", "BEGIN", ready=b"T")
    owner("LOCK TABLE invoice_archive IN ACCESS SHARE MODE", "LOCK TABLE", ready=b"T")
    owner("PREPARE TRANSACTION 'keep_archive'", "PREPARE TRANSACTION")
    with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as sock:
        client.startup(sock, "alice", "info")
        peer = partial(check_query, client, runner, sock)
        peer("SET lock_timeout='180ms'", "SET")
        for target in ("invoice_archive", "invoices CASCADE"):
            peer("BEGIN", "BEGIN", ready=b"T")
            peer("SAVEPOINT before_drop", "SAVEPOINT", ready=b"T")
            peer("DROP TABLE " + target, state="55P03", ready=b"E")
            peer("ROLLBACK TO before_drop", "ROLLBACK", ready=b"T")
            peer("SELECT id FROM invoices", "SELECT 1", [["17"]], ready=b"T")
            peer("COMMIT", "COMMIT")
    owner("ROLLBACK PREPARED 'keep_archive'", "ROLLBACK PREPARED")
    # Old metadata can name a parent whose table is already gone.
    graph = Path(server["dir"]) / "info" / ".inherits"
    original = graph.read_bytes()
    graph.write_bytes(original.rstrip(b"\n") + b"\nabsent_invoice|invoice_archive\n")
    try:
        owner("DROP TABLE IF EXISTS absent_invoice CASCADE", "DROP TABLE")
        owner("SELECT id FROM invoice_archive", "SELECT 1", [["17"]])
    finally:
        graph.write_bytes(original)
    owner("DROP TABLE invoices CASCADE", "DROP TABLE")
    owner("SELECT id FROM invoice_archive", state="42P01")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "drop_list_syntax_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return rows

    try:
        query("CREATE TABLE drop_list_a(id INT);")
        query("CREATE TABLE drop_list_b(id INT);")
        query("INSERT INTO drop_list_a VALUES(1);")
        query("INSERT INTO drop_list_b VALUES(2);")
        for sql in ["DROP TABLE drop_list_a drop_list_b;", "DROP TABLE drop_list_a,;",
                    "DROP TABLE ,drop_list_a;", "DROP TABLE drop_list_a,,drop_list_b;",
                    "DROP TABLE drop_list_a CASCADE drop_list_b;",
                    "DROP TABLE drop_list_a RESTRICT CASCADE;"]:
            _, state, message, _, _ = runner.decode_wire_result(client.simple_query(server["sock"], sql))
            assert state == "42601", (sql, state, message)
            assert query("SELECT id FROM drop_list_a;") == [["1"]]
            assert query("SELECT id FROM drop_list_b;") == [["2"]]
        check_inherited_drop(client, runner, server)
        print("[DROP TABLE LIST SYNTAX PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
