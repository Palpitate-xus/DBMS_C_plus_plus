#!/usr/bin/env python3
"""Change rows selected by typed record-array keys, including after waiting."""
import os
from pathlib import Path
import select
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_record_array_evolution_protocol_e2e_test import array_body, literal


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    legacy = os.environ.get('DBMS_RECORD_MUTATION_UPGRADE_FROM')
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
    table, item, index = 'array_mutation_orders', 'array_mutation_item', 'array_mutation_unique'
    one, one_alt, two, two_alt, changed, missing = (literal(array_body(x)) for x in (
        '(1.00,yes,x)', '(1.0,true,x   )', '(2.00,no,y)', '(2.000,false,y   )', '(7.0,true,w)', '(99.0,false,z)'))
    earlier = literal('[0:0]=' + array_body('(1.000,t,x)'))
    match = f'q.parts IN ({one_alt},{two_alt},{one},NULL)'
    either = f'q.parts={two_alt} OR q.parts IN ({one_alt},{missing})'

    def observe(statement, packets, tag, rows=None, state=None, ready=b'I'):
        nonlocal checks
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (statement, actual, error, message)
        if rows is not None:
            assert sorted(got) == sorted(rows), (statement, got, rows)
        checks += 1
        return got

    def sql(statement, tag, rows=None, state=None, ready=b'I', connection=None):
        return observe(statement, client.simple_query(connection or sock, statement), tag, rows, state, ready)

    def stats():
        rows = sql('SELECT * FROM pg_catalog.pg_stat_tables', 'SELECT 2')
        row, = (entry for entry in rows if entry[0] == table)
        return tuple(map(int, row[3:5]))

    def mutation(statement, tag, rows=None, indexed=None, **kwargs):
        measured = indexed is not None and not reference
        before = stats() if measured else None
        result = sql(statement, tag, rows, **kwargs)
        if measured:
            observed = tuple(b - a for a, b in zip(before, stats(), strict=True))
            assert observed == indexed, (statement, observed, indexed)
        return result

    def marks(expected):
        sql(f'SELECT k,mark FROM {table} ORDER BY k', f'SELECT {len(expected)}',
            [[str(k), str(mark)] for k, mark in expected])

    def wait_for_version(writer, waiter, first, second, tag, rows=None, error=None, repeatable=False):
        sql('BEGIN', 'BEGIN', ready=b'T', connection=writer)
        sql(first, 'UPDATE 1', ready=b'T', connection=writer)
        isolation = 'REPEATABLE READ' if repeatable else 'READ COMMITTED'
        sql(f'BEGIN ISOLATION LEVEL {isolation}', 'BEGIN', ready=b'T', connection=waiter)
        waiter.sendall(client.typed(b'Q', second.encode() + b'\0'))
        assert not select.select([waiter], [], [], 0.25)[0], second
        sql('COMMIT', 'COMMIT', connection=writer)
        observe(second, client.read_until_ready(waiter), tag, rows, error, b'E' if error else b'T')
        sql('ROLLBACK', 'ROLLBACK', connection=waiter)

    try:
        sql(f'CREATE TYPE {item} AS (n numeric, flag boolean, label char(4))', 'CREATE TYPE')
        sql(f'CREATE TABLE {table}(k int PRIMARY KEY, parts {item}[], mark int CHECK(mark >= 0))', 'CREATE TABLE')
        sql('CREATE TABLE array_mutation_anchor(k int)', 'CREATE TABLE')
        sql('INSERT INTO array_mutation_anchor VALUES (1)', 'INSERT 0 1')
        sql(f'INSERT INTO {table} VALUES (1,{one},0),(2,{two},0),(3,NULL,0),(4,{earlier},0)', 'INSERT 0 4')
        sql(f'CREATE UNIQUE INDEX {index} ON {table}(parts)', 'CREATE INDEX')
        if legacy:
            sql('CHECKPOINT', 'CHECKPOINT')
            [path] = Path(server['dir']).rglob(f'{table}_parts.idx')
            marker = lambda: struct.unpack_from('=H', path.read_bytes(), 10)[0]
            assert marker() == 0xc552
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            mutation(f'UPDATE {table} AS q SET mark=mark WHERE {match} RETURNING k,mark', 'UPDATE 2',
                     [['1','0'],['2','0']], indexed=(0, 0))
            mutation(f'DELETE FROM {table} AS q WHERE q.parts IN ({missing},NULL)', 'DELETE 0', indexed=(0, 0))
            sql(f'REINDEX INDEX {index}', 'REINDEX')
            assert marker() == 0xc557

        mutation(f'UPDATE {table} AS q SET mark=mark+1 WHERE {match} RETURNING k,mark', 'UPDATE 2',
                 [['1','1'],['2','1']], indexed=(1, 2))
        mutation(f'UPDATE {table} AS q SET mark=mark+1 WHERE {either}', 'UPDATE 2', indexed=(1, 2))
        mutation(f'DELETE FROM {table} AS q WHERE q.parts IN ({missing},NULL)', 'DELETE 0', indexed=(1, 0))
        mutation(f'DELETE FROM {table} AS q WHERE q.parts NOT IN ({one_alt},NULL)', 'DELETE 0', indexed=(0, 0))
        mutation(f'UPDATE {table} AS q SET mark=10 WHERE q.parts={one_alt} OR k=4 RETURNING k',
                 'UPDATE 2', [['1'],['4']], indexed=(0, 0))
        too_many = ','.join([one_alt] + [missing] * 16)
        mutation(f'UPDATE {table} AS q SET mark=2 WHERE q.parts IN ({too_many}) RETURNING k',
                 'UPDATE 1', [['1']], indexed=(0, 0))
        marks([(1,2),(2,2),(3,0),(4,10)])

        sql('BEGIN', 'BEGIN', ready=b'T')
        sql('SAVEPOINT undo_batch', 'SAVEPOINT', ready=b'T')
        sql(f'UPDATE {table} AS q SET mark=mark+20 WHERE {match}', 'UPDATE 2', ready=b'T')
        sql(f'DELETE FROM {table} AS q WHERE {either}', 'DELETE 2', ready=b'T')
        sql('ROLLBACK TO SAVEPOINT undo_batch', 'ROLLBACK', ready=b'T')
        sql(f'UPDATE {table} AS q SET mark=4-k*3 WHERE {match} RETURNING k', None, state='23514', ready=b'E')
        sql('ROLLBACK TO SAVEPOINT undo_batch', 'ROLLBACK', ready=b'T')
        sql('COMMIT', 'COMMIT')
        marks([(1,2),(2,2),(3,0),(4,10)])

        with connect() as other:
            sql('BEGIN ISOLATION LEVEL REPEATABLE READ', 'BEGIN', ready=b'T', connection=other)
            # Anchor the snapshot without taking a read lock on the table
            # the writer needs to change before the stale-key test.
            sql('SELECT k FROM array_mutation_anchor', 'SELECT 1', [['1']], ready=b'T', connection=other)
            sql(f'UPDATE {table} SET parts={changed} WHERE k=1', 'UPDATE 1')
            sql(f'DELETE FROM {table} WHERE parts={one_alt}', None, state='40001', ready=b'E', connection=other)
            sql('ROLLBACK', 'ROLLBACK', connection=other)
            sql(f'UPDATE {table} SET parts={one} WHERE k=1', 'UPDATE 1')
            wait_for_version(sock, other, f'UPDATE {table} SET parts={changed} WHERE k=1',
                             f'UPDATE {table} AS q SET mark=mark+1 WHERE {match} RETURNING k,mark',
                             'UPDATE 1', [['2','3']])
            wait_for_version(sock, other, f'UPDATE {table} SET mark=23 WHERE k=2',
                             f'DELETE FROM {table} AS q WHERE {match} RETURNING k,mark',
                             'DELETE 1', [['2','23']])
            wait_for_version(sock, other, f'UPDATE {table} SET mark=24 WHERE k=2',
                             f'UPDATE {table} AS q SET mark=mark+1 WHERE {match} RETURNING k',
                             None, error='40001', repeatable=True)
        marks([(1,2),(2,24),(3,0),(4,10)])

        # Change a key through the probe, then find its replacement. RLS
        # must still restrict the same mutation after it is enabled.
        mutation(f'UPDATE {table} SET parts={one} WHERE parts={changed} RETURNING k', 'UPDATE 1', [['1']], indexed=(1,1))
        sql('CREATE ROLE array_mutation_reader', 'CREATE ROLE')
        for privilege in ('SELECT', 'UPDATE', 'DELETE'):
            sql(f'GRANT {privilege} ON {table} TO array_mutation_reader', 'GRANT')
        sql(f'ALTER TABLE {table} ENABLE ROW LEVEL SECURITY', 'ALTER TABLE')
        sql(f'CREATE POLICY array_mutation_visible ON {table} TO array_mutation_reader USING (k=2)', 'CREATE POLICY')
        sql('SET ROLE array_mutation_reader', 'SET')
        sql(f'UPDATE {table} AS q SET mark=25 WHERE {match} RETURNING k', 'UPDATE 1', [['2']])
        sql('RESET ROLE', 'RESET')
        sql(f'ALTER TABLE {table} DISABLE ROW LEVEL SECURITY', 'ALTER TABLE')
        mutation(f'DELETE FROM {table} AS q WHERE {match} RETURNING k,mark',
                 'DELETE 2', [['1','2'],['2','25']], indexed=(1,2))
        marks([(3,0),(4,10)])

        if not reference:
            identity = f"SELECT oid FROM pg_catalog.pg_type WHERE typname='{item}'"
            original_oid = sql(identity, 'SELECT 1')
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'DELETE FROM {table} WHERE parts={earlier} RETURNING k', 'DELETE 1', [['4']], ready=b'T')
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            sql(identity, 'SELECT 1', original_oid)
            marks([(3,0),(4,10)])
            mutation(f'UPDATE {table} SET mark=11 WHERE parts IN ({earlier},{missing}) RETURNING k',
                     'UPDATE 1', [['4']], indexed=(1,1))
            marks([(3,0),(4,11)])
        print(f'{checks} checks passed for record-array mutation selection and recheck.')
    finally:
        if reference:
            sock.close()
        elif server is not None:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
