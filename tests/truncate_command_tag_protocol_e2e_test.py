#!/usr/bin/env python3
"""TRUNCATE command tags, lock timeouts and rollback of a group of tables."""

import importlib.util
from functools import partial
from pathlib import Path
import socket

from session_setting_functions_protocol_e2e_test import Wire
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


def check_cascade_inheritance(check):
    tables = ("sales", "sales_archive", "items", "items_archive", "shipments", "unrelated")
    for definition in (
        "sales(id int PRIMARY KEY)",
        "sales_archive() INHERITS(sales)",
        "items(id int PRIMARY KEY, sale int REFERENCES sales(id))",
        "items_archive() INHERITS(items)",
        "shipments(id int PRIMARY KEY, item int REFERENCES items(id))",
        "unrelated(id int)",
    ):
        check("CREATE TABLE " + definition, "CREATE TABLE")
    for table, values in zip(tables, ("(1)", "(2)", "(3,1)", "(4,99)", "(5,3)", "(6)")):
        check(f"INSERT INTO {table} VALUES{values}", "INSERT 0 1")

    def check_rows(survivors, ready):
        for number, table in enumerate(tables, start=1):
            rows = [[str(number)]] if table in survivors else []
            check(f"SELECT id FROM {table} WHERE id={number}", f"SELECT {len(rows)}", rows, ready=ready)

    check("TRUNCATE sales RESTRICT", state="0A000")
    check_rows(tables, b"I")
    check("BEGIN", "BEGIN", ready=b"T")
    check("TRUNCATE ONLY sales CASCADE", "TRUNCATE TABLE", ready=b"T")
    check_rows(("sales_archive", "items_archive", "unrelated"), b"T")
    check("ROLLBACK", "ROLLBACK")
    check_rows(tables, b"I")
    check("TRUNCATE sales CASCADE", "TRUNCATE TABLE")
    check_rows(("items_archive", "unrelated"), b"I")


def check_damaged_inheritance(client, runner, server):
    check = partial(check_query, client, runner, server["sock"])
    parent, child = "daily_sales", "retail_sales"
    check(f"CREATE TABLE {parent}(id int PRIMARY KEY)", "CREATE TABLE")
    check(f"CREATE TABLE {child}() INHERITS({parent})", "CREATE TABLE")
    check(f"INSERT INTO {parent} VALUES(1)", "INSERT 0 1")
    check(f"INSERT INTO {child} VALUES(2)", "INSERT 0 1")
    graph = Path(server["dir"]) / "info" / ".inherits"
    original = graph.read_bytes()
    for extra_edge in (b"daily_sales|retail_sales", b"other_sales|retail_sales|1"):
        check("BEGIN", "BEGIN", ready=b"T")
        check("SAVEPOINT before_clear", "SAVEPOINT", ready=b"T")
        graph.write_bytes(original.rstrip(b"\n") + b"\n" + extra_edge + b"\n")
        try:
            check(f"TRUNCATE {parent}", state="XX001", ready=b"E")
        finally:
            graph.write_bytes(original)
        check("ROLLBACK TO before_clear", "ROLLBACK", ready=b"T")
        check("COMMIT", "COMMIT")
        check(f"SELECT id FROM {parent} WHERE id=1", "SELECT 1", [["1"]])
        check(f"SELECT id FROM {child} WHERE id=2", "SELECT 1", [["2"]])
    check(f"TRUNCATE {parent}", "TRUNCATE TABLE")
    check(f"SELECT id FROM {parent}", "SELECT 0")
    check(f"SELECT id FROM {child}", "SELECT 0")


def check_mixed_targets(client, sock):
    plain = Wire(client, sock)
    plain.command("CREATE SCHEMA past", "CREATE SCHEMA")
    tables = ('parent_sales', 'child_sales', 'grandchild_sales', 'west_sales', 'past.cascade', 'past."Mi.x"')
    definitions = ('(id int)', '() INHERITS(parent_sales)', '() INHERITS(child_sales)',
                   '() INHERITS(parent_sales)', '(id int)', '(id int)')
    for value, (name, definition) in enumerate(zip(tables, definitions, strict=True), 1):
        plain.command(f"CREATE TABLE {name}{definition}", "CREATE TABLE")
        plain.command(f"INSERT INTO {name} VALUES({value})", "INSERT 0 1")

    def check_rows(survivors, ready):
        for value, name in enumerate(tables, 1):
            rows = [(str(value),)] if name in survivors else []
            plain.query(f"SELECT id FROM {name} WHERE id={value}", rows=rows,
                        tag=f"SELECT {len(rows)}", ready=ready)

    archive = tables[4:]
    cases = (
        ("ONLY child_sales, parent_sales *", archive, None),
        ("ONLY parent_sales, parent_sales *, child_sales", ("west_sales", *archive), None),
        ("parent_sales *, ONLY (child_sales)", archive, None),
        ('ONLY (parent_sales), child_sales *, ONLY (past."Mi.x")', ("west_sales", "past.cascade"), None),
        ('past.CASCADE, ONLY west_sales', (*tables[:3], tables[-1]), None),
        ("ONLY child_sales *, parent_sales", tables, "42601"),
        ("parent_sales RESTRICT RESTART IDENTITY", tables, "42601"),
        ('ONLY (parent_sales), ONLY (past."Mi.x"', tables, "42601"),
        ("ONLY (parent_sales), past.absent", tables, "42P01"),
    )
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for targets, survivors, state in cases:
            plain.command("BEGIN", "BEGIN", ready=b"T")
            plain.command("SAVEPOINT before_clear", "SAVEPOINT", ready=b"T")
            wire.query("TRUNCATE " + targets, state=state, tag=None if state else "TRUNCATE TABLE",
                       ready=b"E" if state else b"T")
            if state:
                plain.command("ROLLBACK TO before_clear", "ROLLBACK", ready=b"T")
            check_rows(survivors, b"T")
            plain.command("ROLLBACK", "ROLLBACK")
            check_rows(tables, b"I")


def check_table_kinds(check):
    check("CREATE SCHEMA reports", "CREATE SCHEMA")
    check("CREATE TABLE public.totals(id int PRIMARY KEY)", "CREATE TABLE")
    check("INSERT INTO public.totals VALUES(7)", "INSERT 0 1")
    check("CREATE MATERIALIZED VIEW reports.totals AS SELECT id FROM public.totals", "SELECT 1")
    check("CREATE MATERIALIZED VIEW reports.later AS SELECT id FROM public.totals WITH NO DATA",
          "CREATE MATERIALIZED VIEW")
    check("CREATE VIEW reports.current_totals AS SELECT id FROM public.totals", "CREATE VIEW")
    check("CREATE SEQUENCE reports.counter", "CREATE SEQUENCE")
    check("SET search_path=reports,public", "SET")
    for name in ("totals", "reports.totals", "reports.later", "reports.current_totals",
                 "reports.counter", "public.totals_pkey"):
        check("TRUNCATE " + name, state="42809")
    check("TRUNCATE reports.absent", state="42P01")
    check("BEGIN", "BEGIN", ready=b"T")
    check("INSERT INTO public.totals VALUES(8)", "INSERT 0 1", ready=b"T")
    check("SAVEPOINT before_clear", "SAVEPOINT", ready=b"T")
    check("TRUNCATE public.totals,reports.totals", state="42809", ready=b"E")
    check("ROLLBACK TO before_clear", "ROLLBACK", ready=b"T")
    check("COMMIT", "COMMIT")
    check("SELECT id FROM public.totals ORDER BY id", "SELECT 2", [["7"], ["8"]])
    check("SELECT id FROM reports.totals", "SELECT 1", [["7"]])
    check("SET search_path=public,reports", "SET")
    check("TRUNCATE totals", "TRUNCATE TABLE")
    check("SELECT id FROM public.totals", "SELECT 0", [])
    check("SELECT id FROM reports.totals", "SELECT 1", [["7"]])
    check("RESET search_path", "RESET")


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
        check = partial(check_query, client, runner, server["sock"])
        check_cascade_inheritance(check)
        check_table_kinds(check)
        check_damaged_inheritance(client, runner, server)
        check_mixed_targets(client, server["sock"])
        print("[TRUNCATE COMMAND TAG PROTOCOL E2E] tags, lock timeouts, rollback and inheritance passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
