#!/usr/bin/env python3
"""Keep warmed inheritance queries correct across DDL, savepoints and startup."""
from contextlib import ExitStack, closing
from pathlib import Path
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    check = Checks(client)
    server = None if reference else runner.start_ours(client)

    def connect():
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
        else:
            sock = socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout())
            client.startup(sock, 'alice', 'info')
        return sock

    a, b, mid, leaf, renamed = 'adj_stock_a', 'adj_stock_b', 'adj_branch_1', 'adj_leaf', 'adj_branch_2'
    fields = [('id', 23), ('qty', 23)]
    root_a, root_b, branch, shared = (1, 10), (2, 20), (3, 30), (4, 40)
    named_checks = 0
    sql = check.query

    def scan(table):
        return f'SELECT id,qty FROM {table} ORDER BY id'

    def rows(wire, table, expected, ready=b'I', fmt=None):
        sql(wire, scan(table), f'SELECT {len(expected)}', expected, fields, ready=ready, fmt=fmt)

    def named(wire, expected):
        nonlocal named_checks
        packets = wire.exchange(wire.bind(b'adj_read', result_format=1) + wire.describe_portal() +
                                wire.execute() + wire.packet(b'S'))
        assert [p for p in packets if p[0] in (b'E', b'C', b'Z')] == [
            (b'C', f'SELECT {len(expected)}'.encode() + b'\0'), (b'Z', b'I')], packets
        assert client.data_row_values(packets) == [
            [value.to_bytes(4, 'big', signed=True) for value in row] for row in expected]
        assert [(field[0].decode(), field[3], field[-1]) for field in
                client.row_description_fields(packets)] == [('id', 23, 1), ('qty', 23, 1)]
        named_checks += 1

    def move(wire, table, old, new, ready=b'T'):
        sql(wire, f'ALTER TABLE {table} NO INHERIT {old}', 'ALTER TABLE', ready=ready)
        sql(wire, f'ALTER TABLE {table} INHERIT {new}', 'ALTER TABLE', ready=ready)

    try:
        with ExitStack() as stack:
            owner = Wire(client, stack.enter_context(closing(connect())) if reference else server['sock'])
            other = Wire(client, stack.enter_context(closing(connect())))
            for table, row in ((a, root_a), (b, root_b)):
                sql(owner, f'CREATE TABLE {table}(id int PRIMARY KEY, qty int)', 'CREATE TABLE')
                sql(owner, f'INSERT INTO {table} VALUES {row}', 'INSERT 0 1')
            rows(other, b, [root_b])  # No inheritance metadata yet.
            prepared = other.exchange(other.parse(scan(b), name=b'adj_read') + other.packet(b'S'))
            assert prepared == [(b'1', b''), (b'Z', b'I')], prepared
            named_checks += 1
            named(other, [root_b])

            sql(owner, f'CREATE TABLE {mid}() INHERITS({a})', 'CREATE TABLE')
            sql(owner, f'CREATE TABLE {leaf}() INHERITS({mid},{a})', 'CREATE TABLE')
            sql(owner, f'INSERT INTO {mid} VALUES {branch}', 'INSERT 0 1')
            sql(owner, f'INSERT INTO {leaf} VALUES {shared}', 'INSERT 0 1')
            rows(other, a, [root_a, branch, shared], fmt=0)
            rows(other, f'ONLY {a}', [root_a], fmt=1)
            named(other, [root_b])

            sql(owner, 'BEGIN', 'BEGIN', ready=b'T')
            sql(owner, 'SAVEPOINT topology', 'SAVEPOINT', ready=b'T')
            move(owner, mid, a, b)
            rows(owner, a, [root_a, shared], ready=b'T')
            rows(owner, b, [root_b, branch, shared], ready=b'T', fmt=1)
            sql(owner, f'UPDATE {b} SET qty=qty+1 WHERE id>2 RETURNING id,qty', 'UPDATE 2',
                [(3, 31), (4, 41)], fields, fmt=1, ready=b'T', unordered=True)
            sql(owner, 'ROLLBACK TO topology', 'ROLLBACK', ready=b'T')
            rows(owner, a, [root_a, branch, shared], ready=b'T')
            rows(owner, b, [root_b], ready=b'T')
            move(owner, mid, a, b)
            sql(owner, 'COMMIT', 'COMMIT')
            named(other, [root_b, branch, shared])
            rows(other, a, [root_a, shared])

            sql(owner, f'ALTER TABLE {mid} RENAME TO {renamed}', 'ALTER TABLE')
            named(other, [root_b, branch, shared])
            sql(owner, f'ALTER TABLE {leaf} NO INHERIT {renamed}', 'ALTER TABLE')
            named(other, [root_b, branch])
            rows(other, a, [root_a, shared])

            if not reference:
                sql(owner, 'BEGIN', 'BEGIN', ready=b'T')
                move(owner, renamed, b, a)
                rows(owner, a, [root_a, branch, shared], ready=b'T')
                runner.restart_ours_after_crash(server, client)
                owner = Wire(client, server['sock'])
                rows(owner, a, [root_a, shared], fmt=1)
                rows(owner, b, [root_b, branch], fmt=1)
                # A directory in place of a warmed metadata file is not
                # an authoritative empty graph. Restore it for normal SQL.
                graph = Path(server['dir']) / 'info' / '.inherits'
                backup = graph.with_suffix('.test-saved')
                graph.rename(backup)
                try:
                    graph.mkdir()
                    sql(owner, scan(a), state='58030')
                finally:
                    if graph.is_dir():
                        graph.rmdir()
                    backup.rename(graph)
                rows(owner, a, [root_a, shared])

            sql(owner, f'DROP TABLE {leaf},{renamed}', 'DROP TABLE')
            rows(owner, a, [root_a], fmt=0)
            rows(owner, b, [root_b], fmt=0)
        print(f'{check.cases + named_checks} checks passed for inheritance invalidation and recovery.')
    finally:
        if server:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
