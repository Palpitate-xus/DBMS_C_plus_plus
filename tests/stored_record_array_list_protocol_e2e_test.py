#!/usr/bin/env python3
"""Named-record array membership and bounded, snapshot-safe batch lookups."""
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
    legacy = os.environ.get('DBMS_RECORD_LIST_UPGRADE_FROM')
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
    table, item, other, index = 'array_list_orders', 'array_list_item', 'array_list_other', 'array_list_unique'
    one, one_alt = (literal(array_body(x)) for x in ('(1.00,yes,x)', '(1.0,true,x   )'))
    two, two_alt = (literal(array_body(x)) for x in ('(2.0,no,y)', '(2.000,false,y   )'))
    new = literal(array_body('(6.0,true,z)'))
    missing = literal(array_body('(44.0,false,z)'))
    earlier = literal('[0:0]=' + array_body('(1.000,t,x)'))
    alternatives = f'parts IN ({one_alt},{two_alt},{one},NULL)'

    def sql(statement, tag, rows=None, state=None, ready=b'I', connection=None):
        nonlocal checks
        packets = client.simple_query(connection or sock, statement)
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (statement, actual, error, message)
        if rows is not None:
            assert got == rows, (statement, got, rows)
        checks += 1
        return got

    def nodes(tree):
        yield tree
        for child in tree['children']:
            yield from nodes(child)

    def select(predicate, ids, fetched=None, ready=b'I', mode=''):
        query = f'SELECT k FROM {table} AS q WHERE {predicate} ORDER BY k {mode}'.strip()
        sql(query, f'SELECT {len(ids)}', [[str(k)] for k in ids], ready=ready)
        if reference or mode:
            return
        result = sql('EXPLAIN (ANALYZE, FORMAT JSON) ' + query, 'EXPLAIN', ready=ready)
        tree = list(nodes(json.loads(result[0][0])['plan']))
        scans = [n for n in tree if n['nodeType'] == 'RecordArrayIndexLookup' and n.get('usedIndex') == 'true']
        heap = [n for n in tree if n['nodeType'] == 'TableScan']
        if fetched is None:
            assert not scans and heap, tree
        else:
            assert len(scans) == 1 and not heap and scans[0]['heapRowsFetched'] == str(fetched), tree

    def truth():
        columns = f'parts IN ({one_alt},NULL),parts NOT IN ({one_alt},NULL)'
        sql(f'SELECT k,{columns} FROM {table} ORDER BY k', 'SELECT 6',
            [['1', 't', 'f'], ['2', None, None], ['3', None, None], ['4', None, None],
             ['5', None, None], ['6', None, None]])
        select(f'parts NOT IN ({one_alt},{two_alt})', [4, 5, 6])
        select(f'parts IN (copy,{two_alt})', [2, 4, 6])
        sql(f'SELECT {one_alt} IN ({one}::{item}[],NULL)', 'SELECT 1', [['t']])
        sql(f"SELECT k FROM {table} WHERE parts IN ({one_alt},'bad') LIMIT 0", None, state='22P02')
        sql(f'SELECT k FROM {table} WHERE parts IN ({one_alt},3)', None, state='42883')
        sql(f'SELECT k FROM {table} WHERE parts IN ({one_alt}::{item}[],{one}::{other}[])', None, state='42883')

    try:
        sql(f'CREATE TYPE {item} AS (n numeric,flag boolean,label char(4))', 'CREATE TYPE')
        sql(f'CREATE TYPE {other} AS (n numeric,flag boolean,label char(4))', 'CREATE TYPE')
        sql(f'CREATE TABLE {table}(k int PRIMARY KEY, parts {item}[], copy {item}[])', 'CREATE TABLE')
        sql(f'INSERT INTO {table} VALUES (1,{one},NULL),(2,{two},NULL),(3,NULL,NULL),'
            f"(4,'{{}}','{{}}'),(5,'{{NULL}}',{one}),(6,{earlier},{earlier})", 'INSERT 0 6')
        if not legacy:
            select(alternatives, [1, 2])
            truth()
        sql(f'CREATE UNIQUE INDEX {index} ON {table}(parts)', 'CREATE INDEX')
        if legacy:
            sql('CHECKPOINT', 'CHECKPOINT')
            [path] = Path(server['dir']).rglob(f'{table}_parts.idx')
            marker = lambda: struct.unpack_from('=H', path.read_bytes(), 10)[0]
            assert marker() == 0xc552
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            select(alternatives, [1, 2])
            sql(f'REINDEX INDEX {index}', 'REINDEX')
            assert marker() == 0xc557
        select(alternatives, [1, 2], 2)
        select(f'q.parts IN ({one_alt}::{item}[],{earlier})', [1, 6], 2)
        select(f'parts={one} OR {one_alt}=q.parts OR parts IN ({two_alt},NULL)', [1, 2], 2)
        select(f'parts IN ({missing},NULL)', [], 0)
        select('parts IN (NULL,NULL)', [], 0)
        select(f'parts IN ({one_alt},NULL) OR q.copy={earlier}', [1, 6])
        select(f'parts IN ({one_alt},NULL) OR parts IS NULL', [1, 3])
        select(f'parts IN ({",".join([one_alt]*17+[two_alt])})', [1, 2])
        select(f"parts IN ('{{}}','{{NULL}}',{earlier})", [4, 5, 6], 3)
        truth()
        select(alternatives, [1, 2], mode='FOR UPDATE')
        select(f'parts NOT IN ({one_alt},NULL)', [], mode='FOR SHARE')

        with connect() as writer:
            sql('BEGIN ISOLATION LEVEL REPEATABLE READ', 'BEGIN', ready=b'T')
            select(alternatives, [1, 2], 2, ready=b'T')
            sql(f'UPDATE {table} SET parts={new} WHERE k=1', 'UPDATE 1', connection=writer)
            select(alternatives, [1, 2], ready=b'T')
            sql('COMMIT', 'COMMIT')
            select(alternatives, [2], 1)
            sql('BEGIN', 'BEGIN', ready=b'T', connection=writer)
            sql(f'DELETE FROM {table} WHERE k=2', 'DELETE 1', ready=b'T', connection=writer)
            select(alternatives, [2])
            select(f'parts IN ({new},{two_alt})', [1], mode='FOR UPDATE SKIP LOCKED')
            sql('ROLLBACK', 'ROLLBACK', connection=writer)
            select(alternatives, [2], 1)
        sql(f'REINDEX INDEX {index}', 'REINDEX')
        if not reference:
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
        select(f'parts IN ({new},{two_alt},NULL)', [1, 2], 2)
        sql(f'DROP TABLE {table}', 'DROP TABLE')
        sql(f'DROP TYPE {other}', 'DROP TYPE')
        sql(f'DROP TYPE {item}', 'DROP TYPE')
        print(f'{checks} checks passed for record-array membership and batch lookups.')
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == '__main__':
    main()
