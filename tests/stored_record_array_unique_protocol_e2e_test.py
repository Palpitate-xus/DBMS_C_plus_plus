#!/usr/bin/env python3
"""Check unique keys on named record arrays, not on their display spellings."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
import os
from pathlib import Path
import socket
import struct
import sys
import time

from compat import pg_diff_runner as runner
from stored_record_array_evolution_protocol_e2e_test import array_body, literal


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    upgrade = os.environ.get('DBMS_RECORD_UNIQUE_UPGRADE_FROM')
    modern_upgrade = os.environ.get('DBMS_RECORD_UNIQUE_MODERN_UPGRADE_FROM')
    assert not (upgrade and modern_upgrade)
    source = upgrade or modern_upgrade
    destination = os.path.abspath(runner.DBMS_MAIN)
    server = None
    if reference:
        assert not source
        host, port, user, database, password = runner._reference_connection_settings()

        def connect():
            connection = socket.create_connection((host, port), timeout=runner.wire_timeout())
            client.startup_reference(connection, user, database, password)
            return connection

        sock = connect()
        runner.verify_reference_version(client, sock)
    else:
        if source:
            runner.DBMS_MAIN = os.path.abspath(source)
        server = runner.start_ours(client)

        def connect():
            connection = socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout())
            client.startup(connection, 'alice', 'info')
            return connection

        sock = server['sock']

    created = []
    count = 0
    item = 'typed_unique_item'
    one = literal(array_body('(1.0,x)'))
    equivalent = literal(array_body('(1.00,x)'))
    two = literal(array_body('(2.0,x)'))
    different_start = literal('[0:0]=' + array_body('(1.00,x)'))

    def sql(query, tag=None, values=None, state=None, ready=b'I', connection=None):
        nonlocal count
        packets = client.simple_query(connection or sock, query)
        result, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (query, actual, error, message, packets)
        if values is not None:
            assert result == values, (query, result, values)
        if state:
            assert not result
        count += 1
        return result

    def create(kind, name, definition):
        sql(f'CREATE {kind} {name} {definition}', 'CREATE ' + kind.replace('UNIQUE ', ''))
        created.append((kind, name))

    def restart():
        nonlocal sock
        runner.restart_ours_after_crash(server, client)
        sock = server['sock']

    def order(name, keys):
        sql(f'SELECT k FROM {name} ORDER BY k', f'SELECT {len(keys)}', [[str(k)] for k in keys])

    try:
        create('TYPE', item, 'AS (n numeric, label text)')
        if modern_upgrade:
            create('TABLE', 'typed_probe_upgraded', f'(k int PRIMARY KEY, bucket int, parts {item}[])')
            create('UNIQUE INDEX', 'typed_probe_upgraded_key', 'ON typed_probe_upgraded(bucket,parts)')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (1,1,{one})', 'INSERT 0 1')
            create('TABLE', 'typed_disk_upgraded', f'(k int PRIMARY KEY, parts {item}[])')
            create('UNIQUE INDEX', 'typed_disk_upgraded_key', 'ON typed_disk_upgraded(parts)')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (1,{one}),(2,{two})', 'INSERT 0 2')
            sql('CHECKPOINT', 'CHECKPOINT')
            [physical_index] = Path(server['dir']).rglob('typed_disk_upgraded_parts.idx')
            marker = lambda: struct.unpack_from('=H', physical_index.read_bytes(), 10)[0]
            assert marker() == 0xc552
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (2,2,{two})', 'INSERT 0 1', ready=b'T')
            sql("PREPARE TRANSACTION 'typed_probe_upgraded_pending'", 'PREPARE TRANSACTION')
            server['process'].args[0] = destination
            restart()
            sql("SET lock_timeout='300ms'", 'SET')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (3,1,{one})', state='23505')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (3,1,{equivalent})', state='23505')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (3,2,{two})', state='55P03')
            sql("COMMIT PREPARED 'typed_probe_upgraded_pending'", 'COMMIT PREPARED')
            sql(f'INSERT INTO typed_probe_upgraded VALUES (3,2,{two})', state='23505')
            order('typed_probe_upgraded', [1, 2])
            sql('RESET lock_timeout', 'RESET')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (3,{equivalent})', state='23505')
            indexed = "SELECT oid FROM pg_class WHERE relname='typed_disk_upgraded_key'"
            oid = sql(indexed, 'SELECT 1')
            sql('REINDEX INDEX typed_disk_upgraded_key', 'REINDEX')
            sql(indexed, 'SELECT 1', oid)
            assert marker() == 0xc557
            restart()
            assert marker() == 0xc557
            sql(f'SELECT k FROM typed_disk_upgraded WHERE parts={equivalent}', 'SELECT 1', [['1']])
            sql(f'INSERT INTO typed_disk_upgraded VALUES (3,{equivalent})', state='23505')
            replacement = literal(array_body('(3.00,x)'))
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql('SAVEPOINT before_key_change', 'SAVEPOINT', ready=b'T')
            sql(f'UPDATE typed_disk_upgraded SET parts={replacement} WHERE k=2', 'UPDATE 1', ready=b'T')
            sql('ROLLBACK TO SAVEPOINT before_key_change', 'ROLLBACK', ready=b'T')
            sql('COMMIT', 'COMMIT')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (3,{two})', state='23505')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (3,{replacement})', 'INSERT 0 1')
            order('typed_disk_upgraded', [1, 2, 3])
            sql('SELECT k FROM typed_disk_upgraded ORDER BY parts DESC,k', 'SELECT 3',
                [['3'], ['2'], ['1']])
            # PREPARE makes the modified pages durable without deciding the
            # transaction. The key replacement and deletion must undo.
            abandoned = literal(array_body('(7.00,x)'))
            sql('CHECKPOINT', 'CHECKPOINT')
            committed_image = physical_index.read_bytes()
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'UPDATE typed_disk_upgraded SET parts={abandoned} WHERE k=2', 'UPDATE 1', ready=b'T')
            sql('DELETE FROM typed_disk_upgraded WHERE k=1', 'DELETE 1', ready=b'T')
            sql("PREPARE TRANSACTION 'typed_disk_abandoned'", 'PREPARE TRANSACTION')
            assert physical_index.read_bytes() != committed_image
            restart()
            assert marker() == 0xc557
            order('typed_disk_upgraded', [1, 2, 3])
            sql("SET lock_timeout='300ms'", 'SET')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (4,{equivalent})', state='55P03')
            sql("ROLLBACK PREPARED 'typed_disk_abandoned'", 'ROLLBACK PREPARED')
            sql('RESET lock_timeout', 'RESET')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (4,{equivalent})', state='23505')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (4,{two})', state='23505')
            sql(f'INSERT INTO typed_disk_upgraded VALUES (4,{abandoned})', 'INSERT 0 1')
        if upgrade:
            create('TABLE', 'typed_unique_legacy', f'(k int PRIMARY KEY, parts {item}[])')
            create('UNIQUE INDEX', 'typed_unique_legacy_key', 'ON typed_unique_legacy(parts)')
            sql(f'INSERT INTO typed_unique_legacy VALUES (1,{one}),(2,{equivalent})', 'INSERT 0 2')
            create('TABLE', 'typed_unique_legacy_pending', f'(k int PRIMARY KEY, parts {item}[])')
            create('UNIQUE INDEX', 'typed_unique_legacy_pending_key', 'ON typed_unique_legacy_pending(parts)')
            sql('CHECKPOINT', 'CHECKPOINT')
            for key, value in ((1, one), (2, two)):
                sql('BEGIN', 'BEGIN', ready=b'T')
                sql(f'INSERT INTO typed_unique_legacy_pending VALUES ({key},{value})', 'INSERT 0 1', ready=b'T')
                sql(f"PREPARE TRANSACTION 'legacy_array_{key}'", 'PREPARE TRANSACTION')
            server['process'].args[0] = destination
            restart()
            sql("SET lock_timeout='300ms'", 'SET')
            sql(f'INSERT INTO typed_unique_legacy_pending VALUES (9,{one})', state='55P03')
            sql(f'INSERT INTO typed_unique_legacy_pending VALUES (9,{equivalent})', state='55P03')
            sql("COMMIT PREPARED 'legacy_array_1'", 'COMMIT PREPARED')
            sql(f'INSERT INTO typed_unique_legacy_pending VALUES (9,{two})', state='55P03')
            sql("ROLLBACK PREPARED 'legacy_array_2'", 'ROLLBACK PREPARED')
            sql(f'INSERT INTO typed_unique_legacy_pending VALUES (9,{equivalent})', state='23505')
            sql(f'INSERT INTO typed_unique_legacy_pending VALUES (2,{two})', 'INSERT 0 1')
            order('typed_unique_legacy_pending', [1, 2])
            sql('RESET lock_timeout', 'RESET')
            query = "SELECT oid FROM pg_class WHERE relname='typed_unique_legacy_key'"
            oid = sql(query, 'SELECT 1')
            [index_file] = Path(server['dir']).rglob('typed_unique_legacy_parts.idx')
            before = (index_file.stat().st_ino, index_file.read_bytes())
            sql('REINDEX INDEX typed_unique_legacy_key', state='23505')
            sql('REINDEX TABLE typed_unique_legacy', state='23505')
            sql(query, 'SELECT 1', oid)
            assert (index_file.stat().st_ino, index_file.read_bytes()) == before
            order('typed_unique_legacy', [1, 2])
            sql('DELETE FROM typed_unique_legacy WHERE k=2', 'DELETE 1')
            sql('REINDEX INDEX typed_unique_legacy_key', 'REINDEX')
            sql(query, 'SELECT 1', oid)
            sql(f'INSERT INTO typed_unique_legacy VALUES (2,{equivalent})', state='23505')

        sql("SET work_mem='64kB'", 'SET')
        create('TABLE', 'typed_unique_build', f'(k int PRIMARY KEY, parts {item}[])')
        # All inputs have a long shared prefix on disk but may differ at the
        # end of the record. A distinct decimal spelling is a true duplicate.
        rows = [f"({k},ARRAY[ROW(1.0,repeat('x',220)||'{k}')::{item}])" for k in range(1, 129)]
        for start in range(0, len(rows), 16):
            sql('INSERT INTO typed_unique_build VALUES ' + ','.join(rows[start:start+16]), 'INSERT 0 16')
        sql(f"INSERT INTO typed_unique_build VALUES (129,ARRAY[ROW(1.00,repeat('x',220)||'1')::{item}])", 'INSERT 0 1')
        invalid_build = 'CREATE UNIQUE INDEX typed_unique_build_key ON typed_unique_build(parts)'
        if reference:
            sql(invalid_build, state='23505')
        else:
            fds = Path('/proc') / str(server['process'].pid) / 'fd'
            root = Path(server['dir']).resolve()
            with ThreadPoolExecutor(max_workers=1) as workers:
                done = workers.submit(sql, invalid_build, state='23505')
                spilled = False
                while not done.done() and not spilled:
                    for fd in fds.iterdir():
                        try:
                            name = str(fd.readlink())
                        except FileNotFoundError:
                            continue
                        if name.startswith(str(root / '.dbms-sort-')) and name.endswith(' (deleted)'):
                            spilled = True
                            break
                    if not spilled:
                        time.sleep(.002)
                done.result()
            assert spilled, 'the rejected index build did not exercise a real temporary sort file'
        sql("SELECT relname FROM pg_class WHERE relname='typed_unique_build_key'", 'SELECT 0', [])
        sql('ALTER TABLE typed_unique_build ADD CONSTRAINT typed_unique_build_check UNIQUE(parts)', state='23505')
        sql('DELETE FROM typed_unique_build WHERE k=129', 'DELETE 1')
        create('UNIQUE INDEX', 'typed_unique_build_key', 'ON typed_unique_build(parts)')
        # These rows would share a legacy prefix beyond the probe budget.
        # A distinct tail is still a distinct value.
        sql(f"INSERT INTO typed_unique_build VALUES (129,ARRAY[ROW(1.0,repeat('x',220)||'1')::{item}])", state='23505')
        sql(f"INSERT INTO typed_unique_build VALUES (129,ARRAY[ROW(1.0,repeat('x',220)||'new')::{item}])", 'INSERT 0 1')
        sql('DELETE FROM typed_unique_build WHERE k=129', 'DELETE 1')
        sql('REINDEX INDEX typed_unique_build_key', 'REINDEX')
        order('typed_unique_build', range(1, 129))

        create('TABLE', 'typed_unique_rows', f'(k int PRIMARY KEY, parts {item}[], mark int)')
        create('UNIQUE INDEX', 'typed_unique_rows_key', 'ON typed_unique_rows(parts)')
        sql(f'INSERT INTO typed_unique_rows VALUES (1,{one},0),(2,{two},0)', 'INSERT 0 2')
        sql(f'INSERT INTO typed_unique_rows VALUES (3,{equivalent},0)', state='23505')
        sql(f'UPDATE typed_unique_rows SET parts={equivalent} WHERE k=2', state='23505')
        sql(f'UPDATE typed_unique_rows SET parts={equivalent} WHERE k=1', 'UPDATE 1')
        sql(f'INSERT INTO typed_unique_rows VALUES (3,{one},0) ON CONFLICT (parts) DO NOTHING', 'INSERT 0 0')
        sql(f'INSERT INTO typed_unique_rows VALUES (3,{one},7) ON CONFLICT (parts) DO UPDATE SET mark=excluded.mark RETURNING k,mark',
            'INSERT 0 1', [['1','7']])
        for spelling in ('+01e0', '0001.0000', '10e-1'):
            exponent = literal(array_body(f'({spelling},x)'))
            sql(f'INSERT INTO typed_unique_rows VALUES (3,{exponent},0) ON CONFLICT (parts) DO NOTHING', 'INSERT 0 0')
        negative_small = literal(array_body('(-0.001e-3,x)'))
        alternate_small = literal(array_body('(-.0000010,x)'))
        sql(f'INSERT INTO typed_unique_rows VALUES (9,{negative_small},0)', 'INSERT 0 1')
        sql(f'INSERT INTO typed_unique_rows VALUES (7,{alternate_small},0)', state='23505')
        sql('DELETE FROM typed_unique_rows WHERE k=9', 'DELETE 1')
        sql(f"INSERT INTO typed_unique_rows VALUES (3,{different_start},0),(4,'{{NULL}}',0),(5,NULL,0),(6,NULL,0)", 'INSERT 0 4')
        sql("INSERT INTO typed_unique_rows VALUES (7,'{NULL}',0)", state='23505')
        sql('REINDEX INDEX typed_unique_rows_key', 'REINDEX')

        create('TABLE', 'typed_unique_composite', f'(k int PRIMARY KEY, bucket int, parts {item}[])')
        sql(f'INSERT INTO typed_unique_composite VALUES (1,20,{one}),(2,21,{equivalent})', 'INSERT 0 2')
        create('UNIQUE INDEX', 'typed_unique_composite_key', 'ON typed_unique_composite(bucket,parts)')
        sql(f'INSERT INTO typed_unique_composite VALUES (3,20,{equivalent})', state='23505')
        sql('UPDATE typed_unique_composite SET bucket=20 WHERE k=2', state='23505')
        sql(f'INSERT INTO typed_unique_composite VALUES (3,20,{different_start})', 'INSERT 0 1')
        sql('REINDEX INDEX typed_unique_composite_key', 'REINDEX')
        sql('REINDEX TABLE typed_unique_composite', 'REINDEX')

        create('TYPE', 'typed_unique_evolved_item', 'AS (n numeric, label text)')
        create('TABLE', 'typed_unique_evolved', '(k int PRIMARY KEY, parts typed_unique_evolved_item[])')
        sql(f'INSERT INTO typed_unique_evolved VALUES (1,{one})', 'INSERT 0 1')
        sql('ALTER TYPE typed_unique_evolved_item ADD ATTRIBUTE ok boolean', 'ALTER TYPE')
        evolved = literal(array_body('(1.000,x,)'))
        sql(f'INSERT INTO typed_unique_evolved VALUES (2,{evolved})', 'INSERT 0 1')
        sql('ALTER TABLE typed_unique_evolved ADD CONSTRAINT typed_unique_e_key UNIQUE(parts)', state='23505')
        sql('DELETE FROM typed_unique_evolved WHERE k=2', 'DELETE 1')
        sql('ALTER TABLE typed_unique_evolved ADD CONSTRAINT typed_unique_e_key UNIQUE(parts)', 'ALTER TABLE')
        sql(f'INSERT INTO typed_unique_evolved VALUES (2,{evolved})', state='23505')
        order('typed_unique_evolved', [1])

        create('TABLE', 'typed_unique_deferred',
               f'(k int PRIMARY KEY, parts {item}[], CONSTRAINT typed_unique_d_key UNIQUE(parts) DEFERRABLE INITIALLY DEFERRED)')
        sql('BEGIN', 'BEGIN', ready=b'T')
        sql(f'INSERT INTO typed_unique_deferred VALUES (1,{one}),(2,{equivalent})', 'INSERT 0 2', ready=b'T')
        sql('COMMIT', state='23505')
        order('typed_unique_deferred', [])
        sql(f'INSERT INTO typed_unique_deferred VALUES (1,{one})', 'INSERT 0 1')
        sql(f'INSERT INTO typed_unique_deferred VALUES (2,{equivalent})', state='23505')

        create('TABLE', 'typed_unique_concurrent', f'(k int PRIMARY KEY, parts {item}[])')
        create('UNIQUE INDEX', 'typed_unique_concurrent_key', 'ON typed_unique_concurrent(parts)')
        with connect() as other, ThreadPoolExecutor(max_workers=1) as workers:
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'INSERT INTO typed_unique_concurrent VALUES (1,{one})', 'INSERT 0 1', ready=b'T')
            waiting = workers.submit(sql, f'INSERT INTO typed_unique_concurrent VALUES (2,{equivalent})', state='23505', connection=other)
            try:
                waiting.result(timeout=.2)
                raise AssertionError('an equivalent key did not wait for the first writer')
            except TimeoutError:
                pass
            finally:
                sql('COMMIT', 'COMMIT')
            waiting.result(timeout=runner.wire_timeout())
        order('typed_unique_concurrent', [1])

        with connect() as other:
            sql('BEGIN ISOLATION LEVEL REPEATABLE READ', 'BEGIN', ready=b'T')
            sql('SELECT k FROM typed_unique_concurrent ORDER BY k', 'SELECT 1', [['1']], ready=b'T')
            sql(f'INSERT INTO typed_unique_concurrent VALUES (2,{two})', 'INSERT 0 1', connection=other)
            sql(f'INSERT INTO typed_unique_concurrent VALUES (3,{two}) ON CONFLICT (parts) DO NOTHING',
                state='40001', ready=b'E')
            sql('ROLLBACK', 'ROLLBACK')
            order('typed_unique_concurrent', [1, 2])

        # A pending DELETE can already remove the physical index entry.
        # A missing raw key must not allow a duplicate before its decision.
        with connect() as other, ThreadPoolExecutor(max_workers=1) as workers:
            retry = f'INSERT INTO typed_unique_concurrent VALUES (3,{two})'
            for decision in ('ROLLBACK', 'COMMIT'):
                sql('BEGIN', 'BEGIN', ready=b'T')
                sql('DELETE FROM typed_unique_concurrent WHERE k=2', 'DELETE 1', ready=b'T')
                should_fail = decision == 'ROLLBACK'
                waiting = workers.submit(sql, retry, tag=None if should_fail else 'INSERT 0 1',
                                         state='23505' if should_fail else None, connection=other)
                try:
                    waiting.result(timeout=.2)
                    raise AssertionError('physical index miss bypassed a pending DELETE')
                except TimeoutError:
                    pass
                finally:
                    sql(decision, decision)
                waiting.result(timeout=runner.wire_timeout())
            order('typed_unique_concurrent', [1, 3])

        create('TYPE', 'typed_unique_json_item', 'AS (payload json)')
        create('TABLE', 'typed_unique_json', '(k int PRIMARY KEY, bucket int, parts typed_unique_json_item[])')
        create('UNIQUE INDEX', 'typed_unique_json_key', 'ON typed_unique_json(bucket,parts)')
        json_key = literal(array_body('(1)'))
        sql(f'INSERT INTO typed_unique_json VALUES (1,10,{json_key}),(2,20,{json_key})', 'INSERT 0 2')
        # A JSON field has no ordering operator. Report the actual comparison
        # failure, roll back the rejected row, and release the relation lock.
        sql(f'INSERT INTO typed_unique_json VALUES (3,10,{json_key})', state='42883')
        sql('UPDATE typed_unique_json SET bucket=10 WHERE k=2', state='42883')
        with connect() as other:
            sql(f'INSERT INTO typed_unique_json VALUES (3,30,{json_key})', 'INSERT 0 1', connection=other)
        order('typed_unique_json', [1, 2, 3])

        if server:
            create('TABLE', 'typed_unique_modern_pending', f'(k int PRIMARY KEY, bucket int, parts {item}[])')
            create('UNIQUE INDEX', 'typed_unique_modern_pending_key', 'ON typed_unique_modern_pending(bucket,parts)')
            sql('CHECKPOINT', 'CHECKPOINT')
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'INSERT INTO typed_unique_modern_pending VALUES (1,10,{one})', 'INSERT 0 1', ready=b'T')
            sql("PREPARE TRANSACTION 'modern_array'", 'PREPARE TRANSACTION')
            restart()
            sql("SET lock_timeout='300ms'", 'SET')
            sql(f'INSERT INTO typed_unique_modern_pending VALUES (2,10,{equivalent})', state='55P03')
            sql(f'INSERT INTO typed_unique_modern_pending VALUES (2,20,{equivalent})', 'INSERT 0 1')
            sql("COMMIT PREPARED 'modern_array'", 'COMMIT PREPARED')
            sql(f'INSERT INTO typed_unique_modern_pending VALUES (3,10,{equivalent})', state='23505')
            order('typed_unique_modern_pending', [1, 2])
            sql('RESET lock_timeout', 'RESET')
            order('typed_unique_rows', [1, 2, 3, 4, 5, 6])
            sql(f'INSERT INTO typed_unique_rows VALUES (9,{one},0)', state='23505')
            order('typed_unique_composite', [1, 2, 3])

        print(f'{count} checks passed for named record array unique keys.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                client.simple_query(sock, 'ROLLBACK')
                for kind, name in reversed(created):
                    client.simple_query(sock, f'DROP {kind.replace("UNIQUE ", "")} IF EXISTS {name}')
            finally:
                sock.close()


if __name__ == '__main__':
    main()
