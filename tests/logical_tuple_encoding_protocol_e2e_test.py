#!/usr/bin/env python3
"""Project logical preview: typed JSON cells preserve NULL and field boundaries."""
import importlib.util
import json
import socket
from pathlib import Path
from functools import partial

from unique_update_batch_protocol_e2e_test import check_query


def check_qualified_publication(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    check('CREATE SCHEMA east', 'CREATE SCHEMA')
    check('CREATE TABLE shipments(id int PRIMARY KEY)', 'CREATE TABLE')
    check('CREATE TABLE east."Quarter.End"(id int PRIMARY KEY)', 'CREATE TABLE')
    check('CREATE TEMP TABLE shipments(id int PRIMARY KEY)', 'CREATE TABLE')
    check('CREATE PUBLICATION bad_temp FOR TABLE shipments', state='22023')
    check('SET search_path TO public,pg_temp', 'SET')
    check('CREATE PUBLICATION shipping FOR TABLE shipments,public.shipments', 'CREATE PUBLICATION')
    check('CREATE UNLOGGED TABLE scratch_shipments(id int)', 'CREATE TABLE')
    check('ALTER PUBLICATION shipping SET TABLE east."Quarter.End",scratch_shipments', state='22023')
    check('ALTER PUBLICATION shipping ADD TABLE absent.shipments', state='3F000')
    check('ALTER PUBLICATION shipping ADD TABLE east.missing', state='42P01')
    check('CREATE REPLICATION SLOT shipping_slot LOGICAL dbms_test_decoding', 'SELECT 1',
          (('shipping_slot', '0'),))
    check('INSERT INTO public.shipments VALUES(1)', 'INSERT 0 1')
    check('INSERT INTO east."Quarter.End" VALUES(2)', 'INSERT 0 1')
    check('ALTER PUBLICATION shipping SET TABLE east."Quarter.End"', 'ALTER PUBLICATION')
    check('INSERT INTO public.shipments VALUES(3)', 'INSERT 0 1')
    check('INSERT INTO east."Quarter.End" VALUES(4)', 'INSERT 0 1')
    rows, state, _, _, tag, _ = runner.decode_wire_result(
        client.simple_query(sock, 'SHOW LOGICAL CHANGES FOR SLOT shipping_slot'), include_types=True)
    assert state is None and tag == 'SELECT 2', (state, tag, rows)
    for (change,), (table, value) in zip(rows, (('shipments', 1), ('east__Quarter.End', 4)), strict=True):
        expected = f'table {table}: INSERT: DBMS_TUPLE_V1:[["int","{value}"]] (xid '
        assert change.startswith(expected), (expected, change)
    check('DROP REPLICATION SLOT shipping_slot', 'DROP REPLICATION')
    check('DROP PUBLICATION shipping', 'DROP PUBLICATION')


def check_inherited_publication(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    check("CREATE TABLE orders(id int PRIMARY KEY)", "CREATE TABLE")
    check("CREATE TABLE east_orders(PRIMARY KEY(id)) INHERITS(orders)", "CREATE TABLE")
    check("CREATE TABLE west_orders(PRIMARY KEY(id)) INHERITS(orders)", "CREATE TABLE")
    check("CREATE TABLE daily_orders(PRIMARY KEY(id)) INHERITS(east_orders, west_orders)",
          "CREATE TABLE")
    check("CREATE PUBLICATION orders_feed FOR TABLE orders", "CREATE PUBLICATION")
    check("CREATE TABLE late_orders(PRIMARY KEY(id)) INHERITS(orders)", "CREATE TABLE")
    check("CREATE REPLICATION SLOT orders_slot LOGICAL dbms_test_decoding", "SELECT 1",
          [("orders_slot", "0")])
    tables = ["orders", "east_orders", "west_orders", "daily_orders", "late_orders"]
    for value, table in enumerate(tables, 1):
        check(f"INSERT INTO {table} VALUES({value})", "INSERT 0 1")

    rows, state, error, _, tag = runner.decode_wire_result(
        client.simple_query(sock, "SHOW LOGICAL CHANGES FOR SLOT orders_slot"))
    assert (state, tag) == (None, "SELECT 4"), (rows, error, tag)
    for value, (table, (change,)) in enumerate(zip(tables[:4], rows, strict=True), 1):
        payload = change.split(" (xid ", 1)[0]
        assert payload == f'table {table}: INSERT: DBMS_TUPLE_V1:[["int","{value}"]]', change
    check("DROP REPLICATION SLOT orders_slot", "DROP REPLICATION")
    check("DROP PUBLICATION orders_feed", "DROP PUBLICATION")
    check("DROP TABLE orders CASCADE", "DROP TABLE")


def check_publication_storage_names(client, runner, server):
    check = partial(check_query, client, runner, server["sock"])
    check('CREATE TABLE cargo(id int)', 'CREATE TABLE')
    check('CREATE TABLE public__cargo(id int)', 'CREATE TABLE')
    check("SELECT relname FROM pg_class WHERE relname LIKE '%cargo' ORDER BY 1",
          'SELECT 2', (('cargo',), ('public__cargo',)))
    directory = Path(server["dir"]) / 'info'
    schema = directory / 'cargo.stc'
    saved = directory / 'cargo.stc.saved'
    schema.rename(saved)
    try:
        check('CREATE PUBLICATION missing_cargo FOR TABLE public.cargo', state='42P01')
        check('CREATE PUBLICATION literal_cargo FOR TABLE public.public__cargo', 'CREATE PUBLICATION')
        assert not (directory / 'missing_cargo.publication').exists()
        assert (directory / 'literal_cargo.publication').read_text().splitlines()[1:] == ['public__cargo']
    finally:
        saved.rename(schema)
    check('DROP PUBLICATION literal_cargo', 'DROP PUBLICATION')


def check_concurrent_publication(client, runner, server):
    edit = partial(check_query, client, runner, server["sock"])
    for name in ("labels", "charges"):
        edit(f"CREATE TABLE {name}(id int PRIMARY KEY)", "CREATE TABLE")
    edit("CREATE PUBLICATION tracked", "CREATE PUBLICATION")
    edit("CREATE PUBLICATION independent", "CREATE PUBLICATION")
    with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as sock:
        client.startup(sock, "alice", "info")
        peer = partial(check_query, client, runner, sock)
        peer("SET lock_timeout='150ms'", "SET")
        edit("BEGIN", "BEGIN", ready=b"T")
        edit("ALTER PUBLICATION tracked ADD TABLE labels", "ALTER PUBLICATION", ready=b"T")
        peer("ALTER PUBLICATION independent ADD TABLE charges", "ALTER PUBLICATION")
        peer("INSERT INTO labels VALUES(7)", "INSERT 0 1")
        peer("ALTER PUBLICATION tracked ADD TABLE charges", state="55P03")
        edit("COMMIT", "COMMIT")
        peer("ALTER PUBLICATION tracked ADD TABLE charges", "ALTER PUBLICATION")
        edit("BEGIN READ ONLY", "BEGIN", ready=b"T")
        edit("DROP PUBLICATION tracked", state="25006", ready=b"E")
        edit("ROLLBACK", "ROLLBACK")
        edit("ALTER PUBLICATION tracked DROP TABLE labels,charges", "ALTER PUBLICATION")


def check_table_ddl_during_prepared_publication(client, runner, server):
    owner = partial(check_query, client, runner, server["sock"])
    with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as sock:
        client.startup(sock, "alice", "info")
        peer = partial(check_query, client, runner, sock)
        peer("SET compatibility_mode=extended", "SET")
        peer("SET lock_timeout='500ms'", "SET")
        for action in ("rename", "drop"):
            original, added = f"{action}_bills", f"{action}_refunds"
            for name in (original, added):
                owner(f"CREATE TABLE {name}(id int PRIMARY KEY)", "CREATE TABLE")
            owner(f"CREATE PUBLICATION feed FOR TABLE {original}", "CREATE PUBLICATION")
            owner("BEGIN", "BEGIN", ready=b"T")
            owner(f"ALTER PUBLICATION feed ADD TABLE {added}", "ALTER PUBLICATION", ready=b"T")
            owner("PREPARE TRANSACTION 'feed_edit'", "PREPARE TRANSACTION")
            if action == "rename":
                peer(f"ALTER TABLE {original} RENAME TO invoices", "ALTER TABLE")
            else:
                peer(f"DROP TABLE {original}", "DROP TABLE")
            peer(f"CREATE TABLE {original}(id int PRIMARY KEY)", "CREATE TABLE")
            peer("COMMIT PREPARED 'feed_edit'", "COMMIT PREPARED")

            peer("CREATE REPLICATION SLOT after_edit LOGICAL dbms_test_decoding",
                 "SELECT 1", (("after_edit", "0"),))
            peer(f"INSERT INTO {original} VALUES(1)", "INSERT 0 1")
            peer(f"INSERT INTO {added} VALUES(2)", "INSERT 0 1")
            expected = [(added, 2)]
            if action == "rename":
                peer("INSERT INTO invoices VALUES(3)", "INSERT 0 1")
                expected.append(("invoices", 3))
            rows, state, _, _, tag, _ = runner.decode_wire_result(
                client.simple_query(sock, "SHOW LOGICAL CHANGES FOR SLOT after_edit"), include_types=True)
            assert state is None and tag == f"SELECT {len(expected)}", (action, rows, state, tag)
            for (change,), (table, value) in zip(rows, expected, strict=True):
                assert change.startswith(f'table {table}: INSERT: DBMS_TUPLE_V1:[["int","{value}"]] (xid '), change
            peer("DROP REPLICATION SLOT after_edit", "DROP REPLICATION")
            peer("DROP PUBLICATION feed", "DROP PUBLICATION")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("logical_tuple_runner", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec); spec.loader.exec_module(runner)
    client = runner.load_protocol_client(); server = runner.start_ours(client)
    checks = 0; failures = []

    def query(sql):
        result = runner.decode_wire_result(client.simple_query(server["sock"], sql), include_types=True)
        assert result[1] is None, (sql, result)
        return result

    def literal(value):
        return "NULL" if value is None else "'" + value.replace("'", "''") + "'"

    def peek(expected, operation, table="tuple_wire"):
        nonlocal checks
        result = query("SHOW LOGICAL CHANGES FOR SLOT tuple_wire_slot")
        checks += 1; parsed = []
        try:
            for row in result[0]:
                # Metadata belongs to the outer message, not to any field.
                text = row[0]; prefix = "table " + table + ": " + operation + ": "
                assert text.startswith(prefix) and text.endswith(")\n")
                payload = text[len(prefix):].rsplit(" (xid ", 1)[0]
                decoder = json.JSONDecoder()
                def cells(encoded):
                    assert encoded.startswith("DBMS_TUPLE_V1:")
                    value, end = decoder.raw_decode(encoded[len("DBMS_TUPLE_V1:"):])
                    return value, end + len("DBMS_TUPLE_V1:")
                if operation == "UPDATE":
                    assert payload.startswith("old-key ")
                    old, end = cells(payload[len("old-key "):])
                    tail = payload[len("old-key ") + end:]
                    assert tail.startswith(" new-tuple ")
                    new, end = cells(tail[len(" new-tuple "):])
                    assert end == len(tail) - len(" new-tuple ")
                    parsed.append([old, new])
                else:
                    if operation == "DELETE":
                        assert payload.startswith("old-key "); payload = payload[len("old-key "):]
                    value, end = cells(payload); assert end == len(payload); parsed.append(value)
            assert result[3] == ["data"] and result[5] == [25]
            assert result[4] == "SELECT " + str(len(expected)) and parsed == expected
            passed = True
        except (AssertionError, ValueError):
            passed = False
        print("LOGICAL_TUPLE_WIRE", operation, "check", checks, "PASS", passed, flush=True)
        if not passed: failures.append((checks, operation, result, expected))

    def confirm():
        query("SHOW LOGICAL CONFIRM FOR SLOT tuple_wire_slot")

    def image(id_, pair):
        return [["int", str(id_)], ["text", pair[0]], ["text", pair[1]]]

    try:
        query("SET compatibility_mode = extended")
        query("CREATE TABLE tuple_wire(id INT PRIMARY KEY,a TEXT,b TEXT)")
        query("CREATE PUBLICATION tuple_wire_pub FOR TABLE tuple_wire")
        query("CREATE REPLICATION SLOT tuple_wire_slot LOGICAL dbms_test_decoding")
        cases = [(None, "x"), ("", "x"), ("a|b", "c"), ("a", "b|c"),
                 ("NULL", None), ('quote"', "back\\slash"), ("line\nnext", "\r\t"),
                 ("中文", "é"), (None, None), ("", "")]
        for i, pair in enumerate(cases, 1):
            query(f"INSERT INTO tuple_wire VALUES({i},{literal(pair[0])},{literal(pair[1])})")
            peek([image(i, pair)], "INSERT"); peek([image(i, pair)], "INSERT"); confirm()
            replacement = cases[i % len(cases)]
            query(f"UPDATE tuple_wire SET a={literal(replacement[0])},b={literal(replacement[1])} WHERE id={i}")
            peek([[image(i, pair), image(i, replacement)]], "UPDATE"); confirm()
            query(f"DELETE FROM tuple_wire WHERE id={i}")
            peek([image(i, replacement)], "DELETE"); confirm()
        query("BEGIN")
        query("INSERT INTO tuple_wire VALUES(99,NULL,'rollback|')")
        peek([], "INSERT"); query("ROLLBACK"); peek([], "INSERT")
        query("BEGIN")
        query("INSERT INTO tuple_wire VALUES(99,'','commit|')")
        peek([], "INSERT"); query("COMMIT")
        peek([image(99, ("", "commit|"))], "INSERT"); confirm()
        query("CREATE TABLE tuple_generated(id INT PRIMARY KEY,a TEXT,n INT GENERATED ALWAYS AS(length(a)) VIRTUAL,v TEXT GENERATED ALWAYS AS(coalesce(a,'fallback')) VIRTUAL)")
        query("ALTER PUBLICATION tuple_wire_pub ADD TABLE tuple_generated")
        for i, value in enumerate((None, "", "x|"), 1):
            generated = [["int", str(i)], ["text", value],
                         ["int", None if value is None else str(len(value))],
                         ["text", "fallback" if value is None else value]]
            query(f"INSERT INTO tuple_generated(id,a) VALUES({i},{literal(value)})")
            peek([generated], "INSERT", "tuple_generated"); confirm()
            query(f"UPDATE tuple_generated SET a={literal(value)} WHERE id={i}")
            peek([[generated, generated]], "UPDATE", "tuple_generated"); confirm()
            query(f"DELETE FROM tuple_generated WHERE id={i}")
            peek([generated], "DELETE", "tuple_generated"); confirm()
        query("ALTER PUBLICATION tuple_wire_pub SET (publish = '')")
        query("INSERT INTO tuple_wire VALUES(150,'pause',NULL)")
        query("UPDATE tuple_wire SET a='changed' WHERE id=150")
        query("DELETE FROM tuple_wire WHERE id=150")
        query("TRUNCATE tuple_wire")
        peek([], "INSERT")
        query("ALTER PUBLICATION tuple_wire_pub SET (publish = insert)")
        query("INSERT INTO tuple_wire VALUES(151,NULL,'resumed')")
        peek([image(151, (None, "resumed"))], "INSERT"); confirm()
        query("UPDATE tuple_wire SET a='quiet' WHERE id=151")
        query("DELETE FROM tuple_wire WHERE id=151")
        peek([], "DELETE")
        query("DROP REPLICATION SLOT tuple_wire_slot")
        query("DROP PUBLICATION tuple_wire_pub")
        query("DROP TABLE tuple_wire")
        query("DROP TABLE tuple_generated")
        check_inherited_publication(client, runner, server["sock"])
        check_qualified_publication(client, runner, server["sock"])
        check_publication_storage_names(client, runner, server)
        check_concurrent_publication(client, runner, server)
        check_table_ddl_during_prepared_publication(client, runner, server)
        print("LOGICAL_TUPLE_WIRE_COMPLETE", checks, "FAILURES", len(failures), flush=True)
        assert checks == 56 and not failures, failures
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
