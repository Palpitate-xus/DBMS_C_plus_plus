#!/usr/bin/env python3
"""Verify exact array lookups, the heap fallback, and current versus old snapshots."""
import json
import os
from pathlib import Path
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_record_array_evolution_protocol_e2e_test import array_body, literal


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    upgrade = os.environ.get('DBMS_RECORD_POINT_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
    if upgrade:
        assert not reference
        runner.DBMS_MAIN = os.path.abspath(upgrade)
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
    table, index, item = 'array_point_orders', 'array_point_unique', 'array_point_item'
    name = lambda *parts: literal(array_body(*parts))
    one = name('(1.0,yes,x,7)')
    equivalent = name('(1.00,true,x   ,7)')
    earlier = literal('[0:0]=' + array_body('(1.000,t,x,7)'))
    with_null = name('(1.0,,x,7)')
    new = name('(6.0,no,q,9)')
    missing = name('(99.0,true,x,7)')

    def sql(query, tag, rows=None, ready=b'I', connection=None, state=None):
        nonlocal checks
        packets = client.simple_query(connection or sock, query)
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (query[:250], actual, error, message)
        if rows is not None:
            assert got == rows, (query, got, rows)
        checks += 1
        return got

    def nodes(tree):
        yield tree
        for child in tree['children']:
            yield from nodes(child)

    def plan(query, fetched, ready=b'I'):
        if reference:
            return
        result = sql('EXPLAIN (ANALYZE, FORMAT JSON) ' + query, 'EXPLAIN', ready=ready)
        tree = list(nodes(json.loads(result[0][0])['plan']))
        scans = [node for node in tree if node['nodeType'] == 'RecordArrayIndexLookup']
        if fetched is None:
            assert not any(n.get('usedIndex') == 'true' for n in scans), tree
            assert any(n['nodeType'] == 'TableScan' for n in tree), tree
        else:
            assert len(scans) == 1 and scans[0]['usedIndex'] == 'true', tree
            assert scans[0]['heapRowsFetched'] == str(fetched) and scans[0]['actualRows'] == fetched, tree
            assert not any(n['nodeType'] == 'TableScan' for n in tree), tree

    def lookup(predicate, ids, fetched, ready=b'I', projection='k', suffix=' ORDER BY k'):
        query = f'SELECT {projection} FROM {table} AS q WHERE {predicate}{suffix}'
        sql(query, f'SELECT {len(ids)}', [[str(k)] for k in ids], ready)
        plan(query, fetched, ready)

    def standard():
        lookup(f'parts={equivalent}', [1], 1)
        lookup(f'{equivalent}=q.parts', [1], 1)
        lookup(f'parts={equivalent}::{item}[]', [1], 1)
        lookup(f'parts=CAST({equivalent} AS {item}[])', [1], 1)
        lookup(f'parts={missing}', [], 0)
        lookup(f'parts={earlier}', [2], 1)
        lookup(f'parts={with_null}', [3], 1)
        lookup("parts='{}'", [4], 1)
        lookup("parts='{NULL}'", [5], 1)
        lookup("parts='{{NULL}}'", [6], 1)
        lookup('parts=NULL', [], None)
        lookup('parts IS NULL', [7, 8], None)

    try:
        sql(f'CREATE TYPE {item} AS (n numeric, flag boolean, label char(4), ordinal int)', 'CREATE TYPE')
        sql(f'CREATE TABLE {table}(k int PRIMARY KEY, parts {item}[], note text)', 'CREATE TABLE')
        sql(f'INSERT INTO {table} VALUES (1,{one},NULL),(2,{earlier},\'note\'),(3,{with_null},NULL),'
            "(4,'{}',NULL),(5,'{NULL}',NULL),(6,'{{NULL}}',NULL),(7,NULL,NULL),(8,NULL,'note')", 'INSERT 0 8')
        if not upgrade:
            lookup(f'parts={equivalent}', [1], None)
        sql(f'CREATE UNIQUE INDEX {index} ON {table}(parts)', 'CREATE INDEX')
        if upgrade:
            sql('CHECKPOINT', 'CHECKPOINT')
            [path] = Path(server['dir']).rglob(f'{table}_parts.idx')
            marker = lambda: struct.unpack_from('=H', path.read_bytes(), 10)[0]
            assert marker() == 0xc552
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            lookup(f'parts={equivalent}', [1], None)
            lookup(f'parts={missing}', [], None)
            sql(f'REINDEX INDEX {index}', 'REINDEX')
            assert marker() == 0xc557
        standard()
        lookup(f'parts={equivalent}', ['t'], 1, projection='note IS NULL')
        lookup(f'parts={equivalent} AND k=1', [1], None)
        lookup(f'parts={equivalent} OR k=2', [1, 2], None)
        if reference:
            # Keep the reference for the existing locking-read gap. The
            # local index path covers ordinary reads, not FOR UPDATE.
            lookup(f'parts={equivalent}', [1], None, suffix=' ORDER BY k FOR UPDATE')
        lookup(f'parts=ARRAY[ROW(1.000,true,\'x\',7)::{item}]', [1], None)
        sql(f'SELECT k FROM {table} WHERE parts=\'{{\"(bad,true,x,7)\"}}\'', None, state='22P02')
        sql(f'SELECT k FROM {table} WHERE parts={equivalent}::{item}[] LIMIT 0', 'SELECT 0', [])
        too_many_dimensions = "'{{{{{{{NULL}}}}}}}'"
        if not reference:
            sql(f'SELECT k FROM {table} WHERE parts={too_many_dimensions}::{item}[] LIMIT 0', 'SELECT 0', [])
        sql(f'SELECT k FROM {table} WHERE parts={too_many_dimensions}::{item}[]', None, state='54000')

        # A current read can select the indexed source. Its repeatable-read
        # snapshot must still see the old key after a different writer commits.
        with connect() as writer:
            sql('BEGIN ISOLATION LEVEL REPEATABLE READ', 'BEGIN', ready=b'T')
            lookup(f'parts={equivalent}', [1], 1, b'T')
            sql(f'UPDATE {table} SET parts={new} WHERE k=1', 'UPDATE 1', connection=writer)
            lookup(f'parts={equivalent}', [1], None, b'T')
            lookup(f'parts={new}', [], None, b'T')
            sql('COMMIT', 'COMMIT')
            lookup(f'parts={equivalent}', [], 0)
            lookup(f'parts={new}', [1], 1)

            sql('BEGIN', 'BEGIN', ready=b'T', connection=writer)
            sql(f'DELETE FROM {table} WHERE k=1', 'DELETE 1', ready=b'T', connection=writer)
            lookup(f'parts={new}', [1], None)
            sql('ROLLBACK', 'ROLLBACK', connection=writer)
            lookup(f'parts={new}', [1], 1)

        sql('BEGIN ISOLATION LEVEL SERIALIZABLE', 'BEGIN', ready=b'T')
        lookup(f'parts={new}', [1], None, b'T')
        sql('COMMIT', 'COMMIT')
        sql(f'REINDEX INDEX {index}', 'REINDEX')
        lookup(f'parts={new}', [1], 1)
        sql('CREATE ROLE array_point_reader', 'CREATE ROLE')
        sql(f'GRANT SELECT ON {table} TO array_point_reader', 'GRANT')
        sql(f'ALTER TABLE {table} ENABLE ROW LEVEL SECURITY', 'ALTER TABLE')
        sql(f'CREATE POLICY array_point_visible ON {table} FOR SELECT TO array_point_reader USING (k=2)',
            'CREATE POLICY')
        sql('SET ROLE array_point_reader', 'SET')
        lookup(f'parts={new}', [], None)
        lookup(f'parts={earlier}', [2], None)
        sql('RESET ROLE', 'RESET')
        sql(f'ALTER TABLE {table} DISABLE ROW LEVEL SECURITY', 'ALTER TABLE')
        if not reference:
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            lookup(f'parts={new}', [1], 1)
            lookup(f'parts={equivalent}', [], 0)
        sql(f'DROP INDEX {index}', 'DROP INDEX')
        lookup(f'parts={new}', [1], None)
        sql('CREATE TYPE array_point_large_item AS (n numeric, label text)', 'CREATE TYPE')
        sql('CREATE TABLE array_point_large(k int PRIMARY KEY, parts array_point_large_item[], note text)',
            'CREATE TABLE')
        long_label = 'label-' * 90
        sql(f"INSERT INTO array_point_large VALUES (1,{name(f'(8.0,{long_label})')},repeat('y',10000))", 'INSERT 0 1')
        sql('CREATE UNIQUE INDEX array_point_large_key ON array_point_large(parts)', 'CREATE INDEX')
        if not reference:
            sql('CHECKPOINT', 'CHECKPOINT')
            [heap] = Path(server['dir']).rglob('array_point_large.dt')
            assert b'__TOAST__' in heap.read_bytes()
        predicate = 'parts=' + name(f'(8.00,{long_label})')
        query = 'SELECT k,length(note) FROM array_point_large WHERE ' + predicate
        sql(query, 'SELECT 1', [['1','10000']])
        plan(query, 1)
        sql('DROP TABLE array_point_large', 'DROP TABLE')
        sql('DROP TYPE array_point_large_item', 'DROP TYPE')
        sql(f'DROP TABLE {table}', 'DROP TABLE')
        sql('DROP ROLE array_point_reader', 'DROP ROLE')
        sql(f'DROP TYPE {item}', 'DROP TYPE')
        print(f'{checks} checks passed for record-array equality queries.')
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == '__main__':
    main()
