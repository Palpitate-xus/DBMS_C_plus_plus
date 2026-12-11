#!/usr/bin/env python3
"""Compare and sort named-record arrays by their declared fields, not display bytes."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import socket
import sys
import time

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import record_text
from stored_record_array_evolution_protocol_e2e_test import array_body, literal


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    upgrade = os.environ.get('DBMS_RECORD_ORDER_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
    server = None
    if reference:
        assert not upgrade
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        if upgrade:
            runner.DBMS_MAIN = os.path.abspath(upgrade)
        server = runner.start_ours(client)
        sock = server['sock']

    created = []
    count = 0
    item, rows, spills = 'typed_order_item', 'typed_order_rows', 'typed_order_spill'
    little = literal(array_body('(1.00,x)'))
    order = f'SELECT k FROM {rows} ORDER BY parts,k'
    expected = [6, 8, 1, 2, 9, 10, 12, 11, 3, 4, 7, 5]

    def sql(query, command, want=None, state=None):
        nonlocal count
        packets = client.simple_query(sock, query)
        values, error, message, _, tag = runner.decode_wire_result(packets)
        assert (tag, error, packets[-1]) == (command, state, (b'Z', b'I')), (query, tag, error, message, packets)
        if want is not None:
            assert values == want, (query, values, want)
        if state:
            assert not values
        count += 1
        return values

    def ids(query, expected):
        return sql(query, f'SELECT {len(expected)}', [[str(k)] for k in expected])

    def create(kind, name, definition):
        sql(f'CREATE {kind} {name} {definition}', f'CREATE {kind}')
        created.append((kind, name))

    def drop(kind, name):
        sql(f'DROP {kind} {name}', f'DROP {kind}')
        created.remove((kind, name))

    def crash():
        nonlocal sock
        runner.restart_ours_after_crash(server, client)
        sock = server['sock']

    try:
        create('TYPE', item, 'AS (n numeric, label text)')
        create('TYPE', 'typed_order_other', 'AS (n numeric, label text)')
        create('TABLE', rows, f'(k int PRIMARY KEY, parts {item}[], other typed_order_other[])')
        row_values = {1: array_body('(1.0,x)'), 2: array_body('(1.00,x)'), 3: array_body('(2,a)'),
                      4: array_body('(10,a)'), 5: None, 6: '{}', 7: '{NULL}',
                      8: '[0:0]=' + array_body('(1,x)'), 9: '[2:2]=' + array_body('(1,x)'),
                      10: array_body(('(1,x)',)), 11: array_body('(1,x)', None),
                      12: array_body('(1,x)', '(2,a)')}
        values = ','.join(f'({k},{literal(v) if v is not None else "NULL"})' for k, v in row_values.items())
        sql(f'INSERT INTO {rows}(k,parts) VALUES ' + values, 'INSERT 0 12')
        if upgrade:
            server['process'].args[0] = destination
            crash()

        def compare():
            ids(f'SELECT k FROM {rows} WHERE parts={little} ORDER BY k', [1, 2])
            ids(f'SELECT k FROM {rows} AS q WHERE {little}=q.parts ORDER BY k', [1, 2])
            ids(f'SELECT k FROM {rows} WHERE parts=CAST({little} AS {item}[]) ORDER BY k', [1, 2])
            ids(f'SELECT k FROM {rows} WHERE parts={little}::{item}[] ORDER BY k', [1, 2])
            ids(f"SELECT k FROM {rows} WHERE parts=ARRAY[ROW(1.000,'x')::{item}] ORDER BY k", [1, 2])
            ids(f'SELECT k FROM {rows} WHERE parts<{little} ORDER BY k', [6, 8])
            ids(f'SELECT k FROM {rows} WHERE parts IS DISTINCT FROM {little} ORDER BY k',
                [3, 4, 5, 6, 7, 8, 9, 10, 11, 12])
            ids(f'SELECT k FROM {rows} WHERE parts IS NOT DISTINCT FROM {little} ORDER BY k', [1, 2])
            ids(f'SELECT k FROM {rows} WHERE parts IS NOT DISTINCT FROM NULL ORDER BY k', [5])
            ids(order, expected)
            ids(f'SELECT k FROM {rows} ORDER BY parts DESC NULLS LAST,k', [7, 4, 3, 11, 12, 10, 9, 1, 2, 8, 6, 5])
            ties = sql(f'SELECT k FROM {rows} ORDER BY parts FETCH FIRST 3 ROWS WITH TIES', 'SELECT 4')
            assert ties[:2] == [['6'],['8']] and sorted(ties[2:]) == [['1'],['2']], ties

        compare()
        create('INDEX', 'typed_order_legacy_key', f'ON {rows}(parts)')
        compare()
        sql(f'SELECT k FROM {rows} WHERE parts={little}::text', None, state='42883')
        sql(f'SELECT k FROM {rows} WHERE parts=other', None, state='42883')
        sql(f"SELECT k FROM {rows} WHERE false AND parts='bad array input'", None, state='22P02')
        if server:
            plan = sql(f'EXPLAIN SELECT k FROM {rows} WHERE parts={little}', 'EXPLAIN')
            assert 'IndexScan' not in str(plan) and 'TypedFilter' in str(plan), plan
        drop('INDEX', 'typed_order_legacy_key')

        create('TABLE', 'typed_order_mutate', f'(k int PRIMARY KEY, parts {item}[], mark int)')
        sql('INSERT INTO typed_order_mutate(k,parts,mark) VALUES ' + ','.join(
            f'({k},{literal(row_values[k])},0)' for k in (1, 2, 3)), 'INSERT 0 3')
        create('INDEX', 'typed_order_mutate_key', 'ON typed_order_mutate(parts)')
        sql(f'UPDATE typed_order_mutate SET mark=1 WHERE parts={little}', 'UPDATE 2')
        sql('SELECT k,mark FROM typed_order_mutate ORDER BY k', 'SELECT 3', [['1','1'],['2','1'],['3','0']])
        updated = sql(f'UPDATE typed_order_mutate SET mark=2 WHERE parts={little}::{item}[] RETURNING k', 'UPDATE 2')
        assert sorted(updated) == [['1'],['2']], updated
        sql(f'DELETE FROM typed_order_mutate WHERE parts={little}', 'DELETE 2')
        sql('SELECT k,mark FROM typed_order_mutate ORDER BY k', 'SELECT 1', [['3','0']])
        drop('INDEX', 'typed_order_mutate_key')

        sql(f'ALTER TYPE {item} ADD ATTRIBUTE flag boolean', 'ALTER TYPE')
        edited = literal(array_body('(1.000,x,)'))
        ids(f'SELECT k FROM {rows} WHERE parts={edited} ORDER BY k', [1, 2])
        ids(order, expected)
        if server:
            crash()
            ids(f'SELECT k FROM {rows} WHERE parts={edited} ORDER BY k', [1, 2])
            ids(order, expected)

        create('TYPE', 'typed_order_holder', f'AS (items {item}[])')
        create('TABLE', 'typed_order_nested', '(k int PRIMARY KEY, parts typed_order_holder[])')
        sql(f"INSERT INTO typed_order_nested VALUES (1,ARRAY[ROW(ARRAY[ROW(1.0,'x',NULL)::{item}])::typed_order_holder])",
            'INSERT 0 1')
        # Parentheses and braces are nested inside the record's quoted field.
        nested = literal(array_body(record_text(array_body('(1.000,x,)'))))
        ids(f'SELECT k FROM typed_order_nested WHERE parts={nested}', [1])

        sql("SET work_mem='64kB'", 'SET')
        create('TABLE', spills, f'(k int PRIMARY KEY, parts {item}[])')
        for start in range(1, 129, 16):
            items = []
            for k in range(start, start+16):
                # Use real row constructors to encode all nested punctuation.
                items.append(f"({k},ARRAY[ROW({129-k},'item-' || repeat('Z',175),true)::{item}])")
            sql(f'INSERT INTO {spills} VALUES ' + ','.join(items), 'INSERT 0 16')
        sort = f'SELECT k FROM {spills} ORDER BY parts'
        if reference:
            ids(sort, list(range(128, 0, -1)))
        else:
            root = Path(server['dir']).resolve()
            fds = Path('/proc') / str(server['process'].pid) / 'fd'
            spilled = False
            with ThreadPoolExecutor(max_workers=1) as worker:
                complete = worker.submit(ids, sort, list(range(128, 0, -1)))
                while not complete.done() and not spilled:
                    for fd in fds.iterdir():
                        try:
                            path = str(fd.readlink())
                        except FileNotFoundError:
                            continue
                        if path.startswith(str(root / '.dbms-sort-')) and path.endswith(' (deleted)'):
                            spilled = True
                            break
                    if not spilled:
                        time.sleep(.002)
                complete.result()
            assert spilled, 'typed array comparison did not survive an observed sort spill'
        print(f'{count} checks passed for named record array comparisons and sorting.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                client.simple_query(sock, 'ROLLBACK')
                while created:
                    drop(*created[-1])
            finally:
                sock.close()


if __name__ == '__main__':
    main()
