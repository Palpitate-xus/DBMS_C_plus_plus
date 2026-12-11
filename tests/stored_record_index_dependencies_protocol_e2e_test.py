#!/usr/bin/env python3
"""Shape changes leave unrelated physical indexes untouched."""
import hashlib
import os
from pathlib import Path
import socket
import sys

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    upgrade = os.environ.get('DBMS_INDEX_SHAPE_UPGRADE_FROM')
    dest = os.path.abspath(runner.DBMS_MAIN)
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
    count = 0
    created = []
    parcel = 'shape_idx_parcel'
    holder = 'shape_idx_holder'
    table = 'shape_idx_rows'
    nested = 'shape_idx_nested'
    indexes = ('shape_idx_code', 'shape_idx_groups', 'shape_idx_label', 'shape_idx_token', 'shape_idx_filter',
               'shape_idx_nest_code')

    def sql(query, tag, expected=None, state=None, tx=b'I'):
        nonlocal count
        packets = client.simple_query(sock, query)
        rows, error, message, _, actual = runner.decode_wire_result(packets)
        assert (error, actual, packets[-1]) == (state, tag, (b'Z', tx)), (query, error, message, packets)
        if expected is not None:
            assert rows == expected, (query, rows, expected)
        if state:
            assert not rows, (query, rows)
        count += 1
        return rows

    def create(kind, name, definition):
        sql(f'CREATE {kind} {name} {definition}', 'CREATE INDEX' if kind == 'UNIQUE INDEX' else f'CREATE {kind}')
        created.append(('INDEX' if kind == 'UNIQUE INDEX' else kind, name))

    def drop(kind, name):
        sql(f'DROP {kind} {name}', f'DROP {kind}')
        created.remove((kind, name))

    def crash():
        nonlocal sock
        runner.restart_ours_after_crash(server, client)
        sock = server['sock']

    def index_ids(tx=b'I'):
        return sql('SELECT ' + ','.join(f"'{index}'::regclass::oid" for index in indexes), 'SELECT 1', tx=tx)

    def file_images(include_identity=False):
        root = Path(server['dir']) / 'info'
        files = [f'{table}.dt', f'{nested}.dt', f'{table}_code.idx', f'{table}.idx_{indexes[1]}',
                 f'{table}_token.hidx', f'{table}_flag.brin', f'{nested}_code.idx',
                 f'{table}.secidx', f'{table}.idxnames', f'{nested}.idxnames']
        expression = [file.name for file in root.glob(f'{table}_*') if 'upper' in file.name.lower() and file.suffix == '.idx']
        assert len(expression) == 1, list(root.glob(f'{table}_*'))
        images = {}
        for name in files + expression:
            file = root / name
            fingerprint = hashlib.sha256(file.read_bytes()).hexdigest()
            st = file.stat()
            images[name] = (fingerprint, st.st_ino, st.st_mtime_ns) if include_identity else fingerprint
        return images

    def read_existing(new_name, dropped=False, tx=b'I'):
        note = None if dropped else 'old, note'
        stmt = (f'SELECT k,(parts[1]).n,(parts[1]).note,(item).note,(parts[1]).{new_name} '
                f'FROM {table} WHERE code=30')
        sql(stmt, 'SELECT 1', [['1','2',note,'separate' if not dropped else None,None]], tx=tx)
        sql(f'SELECT code,((wrapper).items[1]).note FROM {nested} WHERE code=90',
            'SELECT 1', [['90','inner' if not dropped else None]], tx=tx)
        sql(f'SELECT k FROM {table} WHERE token=31 ORDER BY k', 'SELECT 1', [['2']], tx=tx)
        sql(f'SELECT k FROM {table} WHERE shard=4 AND flag>0 ORDER BY k', 'SELECT 2', [['1'],['2']], tx=tx)
        sql(f"SELECT k FROM {table} WHERE upper(label)='BOX' ORDER BY k", 'SELECT 1', [['1']], tx=tx)

    try:
        create('TYPE', parcel, 'AS (n int, note text)')
        create('TYPE', holder, f'AS (items {parcel}[])')
        create('TABLE', table, f'(k int PRIMARY KEY, code int, shard int, flag int, label text, token int, '
                               f'item {parcel}, parts {parcel}[])')
        create('TABLE', nested, f'(k int PRIMARY KEY, code int, wrapper {holder})')
        sql(f"INSERT INTO {table} VALUES "
            f"(1,30,4,1,'box',21,ROW(3,'separate')::{parcel},ARRAY[ROW(2,'old, note')::{parcel},NULL::{parcel}]),"
            f"(2,40,4,2,'bag',31,NULL,ARRAY[ROW(10,'first')::{parcel}]),"
            f"(3,50,5,-1,'pail',41,NULL,NULL)", 'INSERT 0 3')
        sql(f"INSERT INTO {nested} VALUES (1,90,ROW(ARRAY[ROW(7,'inner')::{parcel}])::{holder})", 'INSERT 0 1')
        create('UNIQUE INDEX', indexes[0], f'ON {table}(code) INCLUDE (label)')
        create('INDEX', indexes[1], f'ON {table}(shard,k) INCLUDE (label) WHERE flag>0')
        create('INDEX', indexes[2], f'ON {table}(UPPER(label))')
        create('INDEX', indexes[3], f'ON {table} USING hash (token)')
        create('INDEX', indexes[4], f'ON {table} USING brin (flag)')
        create('INDEX', indexes[5], f'ON {nested}(code)')
        ids = index_ids()
        if upgrade:
            server['process'].args[0] = dest
            crash()
            assert index_ids() == ids
        if server:
            sql('CHECKPOINT', 'CHECKPOINT')
            files_before = file_images(include_identity=True)

        sql(f'ALTER TYPE {parcel} ADD ATTRIBUTE mass int', 'ALTER TYPE')
        read_existing('mass')
        assert index_ids() == ids
        if server:
            sql('CHECKPOINT', 'CHECKPOINT')
            assert file_images(include_identity=True) == files_before, 'heap or unrelated indexes were rebuilt'
            plan = sql(f'EXPLAIN SELECT label FROM {table} WHERE code=30', 'EXPLAIN')
            assert 'IndexScan' in str(plan), plan

        replace = f'ALTER TYPE {parcel} DROP ATTRIBUTE note, ADD ATTRIBUTE note text'
        sql('BEGIN', 'BEGIN', tx=b'T')
        sql('SAVEPOINT layout_a', 'SAVEPOINT', tx=b'T')
        sql(replace, 'ALTER TYPE', tx=b'T')
        read_existing('mass', dropped=True, tx=b'T')
        sql('ROLLBACK TO SAVEPOINT layout_a', 'ROLLBACK', tx=b'T')
        read_existing('mass', tx=b'T')
        sql(replace, 'ALTER TYPE', tx=b'T')
        sql('COMMIT', 'COMMIT')
        read_existing('mass', dropped=True)
        assert index_ids() == ids
        if server:
            sql('CHECKPOINT', 'CHECKPOINT')
            assert file_images() == {name: before[0] for name, before in files_before.items()}, (
                'committed change replaced unrelated file contents')
            crash()
            read_existing('mass', dropped=True)
            assert index_ids() == ids
            sql('BEGIN', 'BEGIN', tx=b'T')
            sql(f'ALTER TYPE {parcel} DROP ATTRIBUTE mass', 'ALTER TYPE', tx=b'T')
            sql(f'UPDATE {table} SET code=35 WHERE k=1', 'UPDATE 1', tx=b'T')
            sql(f'SELECT k FROM {table} WHERE code=35', 'SELECT 1', [['1']], tx=b'T')
            crash()
            read_existing('mass', dropped=True)
            assert index_ids() == ids

        # The retained unique key must still police a write. Indexed values
        # also have to remain usable for new rows with the resulting layout.
        sql(f"INSERT INTO {table}(k,code) VALUES(4,30)", None, state='23505')
        sql(f"INSERT INTO {table} VALUES (4,60,4,1,'new',61,ROW(9,2,'new')::{parcel},"
            f"ARRAY[ROW(8,3,'new')::{parcel}])", 'INSERT 0 1')
        sql(f'SELECT (parts[1]).mass,(item).note FROM {table} WHERE code=60', 'SELECT 1', [['3','new']])

        if server:
            failures = (
                ('shape_idx_affected_key', f'ON {table}(parts)'),
                ('shape_idx_affected_include', f'ON {table}(flag) INCLUDE (item)'),
                ('shape_idx_affected_predicate', f'ON {table}(label) WHERE parts IS NOT NULL'),
                ('shape_idx_affected_nested', f'ON {nested}(wrapper)'),
            )
            for name, definition in failures:
                create('INDEX', name, definition)
                sql(f'ALTER TYPE {parcel} ADD ATTRIBUTE rejected int', None, state='0A000')
                sql(f'SELECT (parts[1]).mass FROM {table} WHERE code=60', 'SELECT 1', [['3']])
                drop('INDEX', name)
            sql(f'ALTER TYPE {parcel} ADD ATTRIBUTE accepted int', 'ALTER TYPE')
            sql(f'SELECT (parts[1]).accepted FROM {table} WHERE code=60', 'SELECT 1', [[None]])
        assert index_ids() == ids
        print(f'{count} checks passed for independent indexes and stored record layouts.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = dest
        else:
            try:
                client.simple_query(sock, 'ROLLBACK')
                while created:
                    drop(*created[-1])
            finally:
                sock.close()


if __name__ == '__main__':
    main()
