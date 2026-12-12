#!/usr/bin/env python3
"""Scalar functions retain declared result types and SQL NULL on the wire."""

import importlib.util
from pathlib import Path
import socket
import struct
import sys


def overload_parameters(runner, client, sock, extended, restart=None):
    def check(sql, tag, state=None, message=None, rows=None, oids=None, ready=b'I'):
        if extended:
            sock.sendall(client.typed(b'P', b'\0' + sql.encode() + b'\0\0\0') +
                         client.typed(b'B', b'\0' * 8) +
                         client.typed(b'D', b'P\0') +
                         client.typed(b'E', b'\0' + struct.pack('!I', 0)) +
                         client.typed(b'S'))
            packets = client.read_until_ready(sock)
            frames = [kind for kind, _ in packets]
            if state is None:
                expected = [b'1', b'2'] + ([b'T'] + [b'D'] * len(rows) if rows is not None else [b'n'])
                assert frames == expected + [b'C', b'Z'], (sql, frames)
            else:
                assert frames[-2:] == [b'E', b'Z'] and b'C' not in frames, (sql, frames)
        else:
            packets = client.simple_query(sock, sql)
        got_rows, error, detail, _, got_tag, got_oids = runner.decode_wire_result(
            packets, include_types=True)
        assert (error, got_tag, packets[-1]) == (state, tag, (b'Z', ready)), (sql, error, detail, packets)
        if message is not None:
            assert detail == message, (sql, detail)
        if rows is not None:
            assert (got_rows, got_oids) == (rows, oids), (sql, got_rows, got_oids)

    name = 'fn_parameters_extended' if extended else 'fn_parameters_simple'
    name_pair = name + '_case'
    reads = f'SELECT {name}(3) AS i, {name}(3::bigint) AS b'
    int_function = f'FUNCTION {name}(value integer) RETURNS integer LANGUAGE sql'
    bigint_function = f'FUNCTION {name}(value bigint) RETURNS bigint LANGUAGE sql'
    create = 'CREATE FUNCTION'
    check('CREATE ' + int_function + ' AS $$ SELECT value + 1 $$', create)
    check('CREATE OR REPLACE ' + int_function + ' AS $$ SELECT value + 2 $$', create)
    check('CREATE OR REPLACE ' + bigint_function + ' AS $$ SELECT 9900000000::bigint $$', create)
    check(reads, 'SELECT 1', rows=[['5', '9900000000']], oids=[23, 20])

    # Unnamed arguments are positional. Quoted names can differ by case.
    check(f'CREATE FUNCTION {name_pair}(integer,integer) RETURNS INT LANGUAGE sql '
          'AS $$ SELECT $1 * 10 + $2 $$', create)
    check(f'CREATE OR REPLACE FUNCTION {name_pair}("Item" integer,item integer) '
          'RETURNS INT LANGUAGE sql AS $$ SELECT $1 * 10 + $2 $$', create)
    check(f'SELECT {name_pair}(3,7) AS value', 'SELECT 1', rows=[['37']], oids=[23])

    check(f'CREATE FUNCTION {name}(Item text,item text) RETURNS integer LANGUAGE sql '
          'AS $$ SELECT 9 $$', None, '42P13', 'parameter name "item" used more than once')
    check(f"SELECT {name}('x'::text,'y'::text)", None, '42883')
    for language, body in [('sql', 'SELECT 8'), ('plpgsql', 'BEGIN RETURN 8; END')]:
        check(f'CREATE OR REPLACE FUNCTION {name_pair}("Item" integer,"Item" integer) '
              f'RETURNS integer LANGUAGE {language} AS $$ {body} $$', None, '42P13',
              'parameter name "Item" used more than once')
    check(f'CREATE OR REPLACE FUNCTION {name}(other bigint) RETURNS bigint LANGUAGE sql '
          'AS $$ SELECT 4::bigint $$', None, '42P13', 'cannot change name of input parameter "value"')
    check(f'CREATE OR REPLACE FUNCTION {name}(value bigint) RETURNS integer LANGUAGE sql '
          'AS $$ SELECT 4 $$', None, '42P13', 'cannot change return type of existing function')

    check('BEGIN', 'BEGIN', ready=b'T')
    check('SAVEPOINT before_replacement', 'SAVEPOINT', ready=b'T')
    check('CREATE OR REPLACE ' + bigint_function + ' AS $$ SELECT 6::bigint $$', create, ready=b'T')
    check(reads, 'SELECT 1', rows=[['5', '6']], oids=[23, 20], ready=b'T')
    check(f'CREATE FUNCTION {name}(value bigint,"value" bigint) RETURNS bigint '
          'LANGUAGE sql AS $$ SELECT 4::bigint $$', None, '42P13',
          'parameter name "value" used more than once', ready=b'E')
    check('ROLLBACK TO SAVEPOINT before_replacement', 'ROLLBACK', ready=b'T')
    check(reads, 'SELECT 1', rows=[['5', '9900000000']], oids=[23, 20], ready=b'T')
    check('COMMIT', 'COMMIT')
    if restart is not None:
        check('BEGIN', 'BEGIN', ready=b'T')
        check('CREATE OR REPLACE ' + int_function + ' AS $$ SELECT 9 $$', create, ready=b'T')
        check(reads, 'SELECT 1', rows=[['9', '9900000000']], oids=[23, 20], ready=b'T')
        sock = restart()
        check(reads, 'SELECT 1', rows=[['5', '9900000000']], oids=[23, 20])
        check(f'SELECT {name_pair}(3,7) AS value', 'SELECT 1', rows=[['37']], oids=[23])

    check(f'DROP FUNCTION {name}(bigint)', 'DROP FUNCTION')
    check(f'SELECT {name}(3::bigint)', None, '42883')
    check(f'SELECT {name}(3) AS value', 'SELECT 1', rows=[['5']], oids=[23])
    check(f'DROP FUNCTION {name}(integer)', 'DROP FUNCTION')
    check(f'DROP FUNCTION {name_pair}(integer,integer)', 'DROP FUNCTION')
    print('[FUNCTION OVERLOAD PARAMETERS]', 'extended' if extended else 'simple', 'passed')


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "function_result_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = sys.argv[1:] == ['--reference18']
    assert not sys.argv[1:] or reference
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as sock:
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
            for extended in (False, True):
                overload_parameters(runner, client, sock, extended)
        return
    server = runner.start_ours(client)
    try:
        def restart():
            runner.restart_ours_after_crash(server, client)
            return server['sock']

        for extended in (False, True):
            overload_parameters(runner, client, server['sock'], extended, restart)

        setup = [
            ("CREATE FUNCTION fn_twice(x INT) RETURNS INT LANGUAGE plpgsql "
             "AS $$ BEGIN RETURN x * 2; END $$"),
            ("CREATE FUNCTION fn_add(a INT, b INT) RETURNS BIGINT "
             "LANGUAGE plpgsql AS $$ BEGIN RETURN a + b; END $$"),
            ("CREATE FUNCTION fn_null() RETURNS INT LANGUAGE plpgsql "
             "AS $$ BEGIN RETURN NULL; END $$"),
            ("CREATE FUNCTION fn_text_null() RETURNS TEXT LANGUAGE plpgsql "
             "AS $$ BEGIN RETURN 'null'; END $$"),
            ("CREATE FUNCTION fn_flag() RETURNS BOOLEAN LANGUAGE plpgsql "
             "AS $$ BEGIN RETURN true; END $$"),
            ("CREATE FUNCTION fn_sql_add(x INT) RETURNS INT LANGUAGE sql "
             "AS $$ SELECT x + 1 $$"),
            ("CREATE FUNCTION fn_sql_label(x TEXT) RETURNS TEXT LANGUAGE sql "
             "AS $$ SELECT x || '-x-' $$"),
            ("CREATE FUNCTION fn_sql_echo(x INT) RETURNS INT LANGUAGE sql "
             "AS $$ SELECT x $$"),
            ("CREATE FUNCTION fn_sql_text_null() RETURNS TEXT LANGUAGE sql "
             "AS $$ SELECT 'null' $$"),
            ("CREATE FUNCTION fn_sql_from() RETURNS INT LANGUAGE sql "
             "AS $$ SELECT id FROM fn_inputs $$"),
            ("CREATE FUNCTION fn_strict(x INT) RETURNS INT STRICT "
             "LANGUAGE sql AS $$ SELECT 7 $$"),
            ("CREATE FUNCTION fn_strict_long(x INT) RETURNS INT "
             "RETURNS NULL ON NULL INPUT "
             "LANGUAGE plpgsql AS $$ BEGIN RETURN 7; END $$"),
            ("CREATE FUNCTION fn_called(x INT) RETURNS INT CALLED ON NULL INPUT "
             "LANGUAGE sql AS $$ SELECT 7 $$"),
            ("CREATE FUNCTION fn_replace(x INT) RETURNS INT LANGUAGE sql "
             "AS $$ SELECT x + 1 $$"),
            "CREATE TABLE fn_inputs (id INT, missing INT)",
            "INSERT INTO fn_inputs VALUES (5, NULL)",
        ]
        for sql in setup:
            rows, state, message, headers = runner.ours_query(
                client, server["sock"], sql)
            assert state is None, (sql, state, message, rows, headers)

        rejected = [
            ("CREATE FUNCTION bad_type() RETURNS no_such_type LANGUAGE sql "
             "AS $$ SELECT 1 $$"),
            ("CREATE FUNCTION bad_parameter(x no_such_type) RETURNS INT "
             "LANGUAGE sql AS $$ SELECT 1 $$"),
            ("CREATE FUNCTION bad_language() RETURNS INT LANGUAGE python "
             "AS $$ SELECT 1 $$"),
        ]
        for sql in rejected:
            rows, state, message, headers = runner.ours_query(
                client, server["sock"], sql)
            assert state is not None, (sql, rows, headers)

        rows, state, message, headers = runner.ours_query(
            client, server["sock"],
            "CREATE OR REPLACE FUNCTION fn_replace(x INTEGER) RETURNS INTEGER "
            "STRICT LANGUAGE sql AS $$ SELECT x + 2 $$")
        assert state is None, (state, message)
        rows, state, message, headers = runner.ours_query(
            client, server["sock"],
            "CREATE FUNCTION bad_result() RETURNS INT LANGUAGE sql "
            "AS $$ SELECT 'abc' $$")
        assert state is None, (state, message)
        rows, state, message, headers = runner.ours_query(
            client, server["sock"], "SELECT bad_result();")
        assert state is not None, (rows, headers)

        result = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "SELECT fn_twice(4) AS doubled, fn_add(20, 22) AS total, "
                "fn_null() AS missing, fn_text_null() AS literal, "
                "fn_flag() AS flag;"),
            include_types=True)
        rows, state, message, headers, tag, type_oids = result
        assert state is None, (state, message)
        assert headers == ["doubled", "total", "missing", "literal", "flag"], headers
        assert rows == [["8", "42", None, "null", "t"]], rows
        assert type_oids == [23, 20, 23, 25, 16], type_oids
        assert tag == "SELECT 1", tag

        result = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "SELECT fn_strict(NULL) AS short_form, "
                "fn_strict_long(NULL) AS long_form, "
                "fn_called(NULL) AS called, fn_replace(3) AS replaced;"),
            include_types=True)
        rows, state, message, headers, tag, type_oids = result
        assert state is None, (state, message)
        assert rows == [[None, None, "7", "5"]], rows
        assert type_oids == [23, 23, 23, 23], type_oids
        assert tag == "SELECT 1", tag

        result = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "SELECT fn_sql_add(1 + 2) AS computed, "
                "fn_sql_label('ok') AS label, fn_sql_echo(NULL) AS missing, "
                "fn_sql_text_null() AS literal;"),
            include_types=True)
        rows, state, message, headers, tag, type_oids = result
        assert state is None, (state, message)
        assert rows == [["4", "ok-x-", None, "null"]], rows
        assert headers == ["computed", "label", "missing", "literal"], headers
        assert type_oids == [23, 25, 23, 25], type_oids
        assert tag == "SELECT 1", tag

        result = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "SELECT fn_twice(id) AS doubled, fn_sql_add(id) AS added, "
                "fn_sql_echo(missing) AS absent FROM fn_inputs;"),
            include_types=True)
        rows, state, message, headers, tag, type_oids = result
        assert state is None, (state, message)
        assert rows == [["10", "6", None]], rows
        assert headers == ["doubled", "added", "absent"], headers
        assert type_oids == [23, 23, 23], type_oids
        assert tag == "SELECT 1", tag

        for sql in ["SELECT fn_sql_add();"]:
            rows, state, message, headers = runner.ours_query(
                client, server["sock"], sql)
            assert state == "42883", (sql, state, message, rows, headers)

        # Preserve the original table-reading SQL as an exact positive
        # assertion now that whole SQL-function query bodies are executable.
        result = runner.decode_wire_result(
            client.simple_query(server["sock"], "SELECT fn_sql_from();"),
            include_types=True)
        rows, state, message, headers, tag, type_oids = result
        assert state is None, (state, message)
        assert rows == [["5"]], rows
        assert headers == ["fn_sql_from"], headers
        assert tag == "SELECT 1", tag
        assert type_oids == [23], type_oids

        # An error after function execution must not poison the connection.
        rows, state, message, headers = runner.ours_query(
            client, server["sock"], "SELECT 1 AS alive;")
        assert state is None and rows == [["1"]], (state, message, rows)
        print("[FUNCTION RESULT PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
