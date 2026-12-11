#!/usr/bin/env python3
"""Typed record-array qualification before and after locking a row version."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
import os
from pathlib import Path
import socket
import struct
import sys
from threading import Event

from compat import pg_diff_runner as runner
from stored_record_array_evolution_protocol_e2e_test import array_body, literal


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    legacy = os.environ.get('DBMS_RECORD_LOCK_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
    if legacy:
        assert not reference
        runner.DBMS_MAIN = os.path.abspath(legacy)
    server = None if reference else runner.start_ours(client)

    def connect():
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            connection = socket.create_connection((host, port), timeout=runner.wire_timeout())
            client.startup_reference(connection, user, database, password)
        else:
            connection = socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout())
            client.startup(connection, 'alice', 'info')
        return connection

    sock = connect() if reference else server['sock']
    if reference:
        runner.verify_reference_version(client, sock)
    checks = 0
    table, item, index = 'array_lock_orders', 'array_lock_item', 'array_lock_uniq'
    one = literal(array_body('(1.0,yes,x,7)'))
    equal = literal(array_body('(1.00,true,x   ,7)'))
    two = literal(array_body('(2.0,no,y,8)'))
    changed = literal(array_body('(3.0,false,z,9)'))
    lower = literal('[0:0]=' + array_body('(1.000,t,x,7)'))
    null_field = literal(array_body('(1.000,,x,7)'))
    point = f'SELECT k,note FROM {table} WHERE parts={equal}'

    def sql(statement, tag, rows=None, state=None, ready=b'I', connection=None):
        nonlocal checks
        packets = client.simple_query(connection or sock, statement)
        values, actual_state, message, _, actual_tag = runner.decode_wire_result(packets)
        assert (actual_tag, actual_state, packets[-1]) == (tag, state, (b'Z', ready)), (
            statement, actual_tag, actual_state, message, packets[-1])
        if rows is not None:
            assert values == rows, (statement, values, rows)
        checks += 1

    def ids(predicate, expected, mode='FOR UPDATE', connection=None, ready=b'I', suffix='ORDER BY k'):
        sql(f'SELECT k FROM {table} AS q WHERE {predicate} {suffix} {mode}',
            f'SELECT {len(expected)}', [[str(k)] for k in expected], ready=ready, connection=connection)

    def equality():
        ids(f'parts={equal}', [1])
        ids(f'{equal}=q.parts', [1], 'FOR SHARE')
        ids(f'q.parts={equal}', [1], 'FOR UPDATE NOWAIT')
        sql(f'SELECT "Current Order".k FROM {table} AS "Current Order" '
            f'WHERE {equal}="Current Order".parts FOR UPDATE', 'SELECT 1', [['1']])
        sql(f'SELECT k FROM {table} AS q WHERE {equal}=other.parts FOR UPDATE', None, state='42P01')
        ids(f'parts=CAST({equal} AS {item}[])', [1])
        ids(f'parts={equal}::{item}[]', [1])
        ids(f"parts=ARRAY[ROW(1.0,true,'x',7)::{item}]", [1])
        ids(f'(parts={equal} AND k>0) OR parts IS NULL', [1, 3])
        ids(f'parts IS NOT DISTINCT FROM {equal}', [1])
        ids(f'parts IS DISTINCT FROM {equal}', [2, 3, 4, 5, 6])
        ids(f'parts={lower}', [4])
        ids(f'parts={null_field}', [5])
        ids("parts='{NULL}'", [6])
        ids('parts=NULL', [])

    def wait_for_version(writer, reader, mutation, final_statement, tag, rows, *,
                         isolation=None, rollback=False, state=None, verify_locked=False):
        sql('BEGIN', 'BEGIN', ready=b'T', connection=writer)
        for change in (mutation,) if isinstance(mutation, str) else mutation:
            sql(change, change.split(' ', 1)[0] + ' 1', ready=b'T', connection=writer)
        if isolation:
            sql('BEGIN ISOLATION LEVEL ' + isolation, 'BEGIN', ready=b'T', connection=reader)
            sql('SELECT 1', 'SELECT 1', [['1']], ready=b'T', connection=reader)
        begun = Event()

        def execute():
            begun.set()
            sql(final_statement, tag, rows, state=state,
                ready=(b'E' if state else b'T') if isolation else b'I', connection=reader)

        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(execute)
            assert begun.wait(5)
            try:
                future.result(timeout=.35)
            except TimeoutError:
                pass
            else:
                raise AssertionError('locking query returned while the matching row was still locked')
            end = 'ROLLBACK' if rollback else 'COMMIT'
            sql(end, end, connection=writer)
            future.result(timeout=20)
        if isolation:
            if verify_locked:
                sql(f'SELECT k FROM {table} WHERE k=1 FOR UPDATE NOWAIT', None,
                    state='55P03', connection=writer)
            sql('ROLLBACK', 'ROLLBACK', connection=reader)

    try:
        sql(f'CREATE TYPE {item} AS (n numeric,flag boolean,label char(4),ordinal int)', 'CREATE TYPE')
        sql(f'CREATE TABLE {table}(k int PRIMARY KEY,parts {item}[],note text)', 'CREATE TABLE')
        sql(f"INSERT INTO {table} VALUES (1,{one},'initial'),(2,{two},'neighbor'),(3,NULL,NULL),"
            f"(4,{lower},NULL),(5,{null_field},NULL),(6,'{{NULL}}',NULL)", 'INSERT 0 6')
        if not legacy:
            equality()
        sql(f'CREATE UNIQUE INDEX {index} ON {table}(parts)', 'CREATE INDEX')
        if legacy:
            sql('CHECKPOINT', 'CHECKPOINT')
            [path] = Path(server['dir']).rglob(f'{table}_parts.idx')
            marker = lambda: struct.unpack_from('=H', path.read_bytes(), 10)[0]
            assert marker() == 0xc552
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            equality()
            sql(f'REINDEX INDEX {index}', 'REINDEX')
            assert marker() == 0xc557
        equality()
        with connect() as other:
            sql('BEGIN', 'BEGIN', ready=b'T')
            ids(f'parts={equal}', [1], ready=b'T')
            sql(point + ' FOR SHARE NOWAIT', None, state='55P03', connection=other)
            sql(point + ' FOR UPDATE SKIP LOCKED', 'SELECT 0', [], connection=other)
            ids(f'parts={two}', [2], 'FOR UPDATE NOWAIT', connection=other)
            sql('ROLLBACK', 'ROLLBACK')

            sql('BEGIN', 'BEGIN', ready=b'T')
            ids(f'parts={equal}', [1], 'FOR SHARE', ready=b'T')
            sql(point + ' FOR SHARE NOWAIT', 'SELECT 1', [['1', 'initial']], connection=other)
            sql(point + ' FOR UPDATE NOWAIT', None, state='55P03', connection=other)
            sql('ROLLBACK', 'ROLLBACK')

            sql('BEGIN', 'BEGIN', ready=b'T')
            sql('SAVEPOINT before_lock', 'SAVEPOINT', ready=b'T')
            ids(f'parts={equal}', [1], ready=b'T')
            sql(point + ' FOR UPDATE NOWAIT', None, state='55P03', connection=other)
            sql('ROLLBACK TO SAVEPOINT before_lock', 'ROLLBACK', ready=b'T')
            sql(point + ' FOR UPDATE NOWAIT', 'SELECT 1', [['1', 'initial']], connection=other)
            sql('ROLLBACK', 'ROLLBACK')

            sql('BEGIN', 'BEGIN', ready=b'T')
            both = f'parts={equal} OR parts={two}'
            ids(both, [], suffix='ORDER BY k LIMIT 0', ready=b'T')
            sql(point + ' FOR UPDATE NOWAIT', 'SELECT 1', [['1', 'initial']], connection=other)
            ids(both, [1], suffix='ORDER BY k LIMIT 1', ready=b'T')
            sql(point + ' FOR UPDATE NOWAIT', None, state='55P03', connection=other)
            ids(f'parts={two}', [2], 'FOR UPDATE NOWAIT', connection=other)
            sql('ROLLBACK', 'ROLLBACK')

            wait_for_version(sock, other, f"UPDATE {table} SET note='committed' WHERE k=1",
                point + ' FOR UPDATE', 'SELECT 1', [['1', 'committed']], isolation='READ COMMITTED',
                verify_locked=True)
            wait_for_version(sock, other, f"UPDATE {table} SET note='discarded' WHERE k=1",
                point + ' FOR SHARE', 'SELECT 1', [['1', 'committed']], rollback=True)
            wait_for_version(sock, other, f'UPDATE {table} SET parts={changed} WHERE k=1',
                point + ' FOR UPDATE', 'SELECT 0', [])
            sql(f'UPDATE {table} SET parts={one} WHERE k=1', 'UPDATE 1')
            wait_for_version(sock, other, f"UPDATE {table} SET note='later' WHERE k=1",
                point + ' FOR UPDATE', None, [], isolation='REPEATABLE READ', state='40001')
            wait_for_version(sock, other,
                (f"UPDATE {table} SET note='intermediate' WHERE k=1",
                 f"UPDATE {table} SET note='last version' WHERE k=1"),
                f'SELECT k,note FROM {table} WHERE k=1 FOR UPDATE', 'SELECT 1', [['1', 'last version']])
            wait_for_version(sock, other, f'DELETE FROM {table} WHERE k=1',
                point + ' FOR UPDATE', 'SELECT 0', [])
            sql(f"INSERT INTO {table} VALUES (1,{one},'reinserted')", 'INSERT 0 1')
        sql(f'REINDEX INDEX {index}', 'REINDEX')
        if not reference:
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
        sql(point + ' FOR UPDATE', 'SELECT 1', [['1', 'reinserted']])
        sql(f'DROP TABLE {table}', 'DROP TABLE')
        sql(f'DROP TYPE {item}', 'DROP TYPE')
        print(f'{checks} checks passed for locking record-array queries.')
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == '__main__':
    main()
