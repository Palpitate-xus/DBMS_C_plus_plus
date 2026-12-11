#!/usr/bin/env python3
"""Only a connection's own temporary descendants participate in inherited data access."""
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

    root = 'visible_stock'
    permanent = 'visible_archive'
    local = 'visible_pick'
    grandchild = 'visible_packing'
    fields = [('id', 23), ('qty', 23)]
    durable = [(1, 5), (2, 6)]
    owner_rows = durable + [(10, 7)]
    peer_rows = durable + [(20, 8), (21, 9)]
    scan = f'SELECT id,qty FROM {root} ORDER BY id'

    try:
        with ExitStack() as stack:
            owner = Wire(client, stack.enter_context(closing(connect())) if reference else server['sock'])
            peer = Wire(client, stack.enter_context(closing(connect())))
            observer = Wire(client, stack.enter_context(closing(connect())))
            sql = check.query
            sql(owner, f'CREATE TABLE {root}(id int PRIMARY KEY, qty int)', 'CREATE TABLE')
            sql(owner, f'CREATE TABLE {permanent}() INHERITS({root})', 'CREATE TABLE')
            sql(owner, f'INSERT INTO {root} VALUES (1,5)', 'INSERT 0 1')
            sql(owner, f'INSERT INTO {permanent} VALUES (2,6)', 'INSERT 0 1')
            for wire, row in ((owner, (10, 7)), (peer, (20, 8))):
                sql(wire, f'CREATE TEMP TABLE {local}() INHERITS({root})', 'CREATE TABLE')
                sql(wire, f'INSERT INTO {local} VALUES {row}', 'INSERT 0 1')
            sql(peer, f'CREATE TEMP TABLE {grandchild}() INHERITS({local})', 'CREATE TABLE')
            sql(peer, f'INSERT INTO {grandchild} VALUES (21,9)', 'INSERT 0 1')

            for mode in (None, 0, 1):
                for wire, rows in ((observer, durable), (owner, owner_rows), (peer, peer_rows)):
                    sql(wire, scan, f'SELECT {len(rows)}', rows, fields, fmt=mode)
            sql(owner, f'SELECT id,qty FROM ONLY {root}', 'SELECT 1', durable[:1], fields)
            sql(peer, f'SELECT id,qty FROM {local} ORDER BY id', 'SELECT 2', peer_rows[2:], fields)
            sql(observer, f'SELECT count(*) FROM {root}', 'SELECT 1', [(2,)])

            sql(owner, 'BEGIN', 'BEGIN', ready=b'T')
            sql(owner, scan + ' FOR UPDATE', 'SELECT 3', owner_rows, fields, ready=b'T')
            sql(owner, 'SAVEPOINT picking', 'SAVEPOINT', ready=b'T')
            sql(owner, f'UPDATE {root} SET qty=qty+1 RETURNING id,qty', 'UPDATE 3',
                [(1, 6), (2, 7), (10, 8)], fields, ready=b'T', fmt=1, unordered=True)
            sql(owner, f'DELETE FROM {root} WHERE id>=10 RETURNING id,qty', 'DELETE 1',
                [(10, 8)], fields, ready=b'T')
            sql(owner, f'SELECT id,qty FROM ONLY {local}', 'SELECT 0', [], fields, ready=b'T')
            sql(owner, 'ROLLBACK TO picking', 'ROLLBACK', ready=b'T')
            sql(owner, scan, 'SELECT 3', owner_rows, fields, ready=b'T')
            sql(owner, 'COMMIT', 'COMMIT')
            sql(peer, scan, 'SELECT 4', peer_rows, fields)

            # LOCK TABLE is a topology operation, not a row-access plan.
            sql(peer, 'BEGIN', 'BEGIN', ready=b'T')
            sql(peer, f'LOCK TABLE ONLY {local} IN ACCESS EXCLUSIVE MODE', 'LOCK TABLE', ready=b'T')
            sql(observer, 'BEGIN', 'BEGIN', ready=b'T')
            sql(observer, f'LOCK TABLE ONLY {root} IN ACCESS SHARE MODE NOWAIT', 'LOCK TABLE', ready=b'T')
            sql(observer, f'LOCK TABLE {root} IN ACCESS SHARE MODE NOWAIT', state='55P03', ready=b'E')
            sql(observer, 'ROLLBACK', 'ROLLBACK')
            sql(peer, 'ROLLBACK', 'ROLLBACK')

            sql(peer, f'DELETE FROM {root} WHERE id=21', 'DELETE 1')
            sql(peer, scan, 'SELECT 3', peer_rows[:-1], fields)
            sql(owner, scan, 'SELECT 3', owner_rows, fields)
            if not reference:
                sql(owner, 'BEGIN', 'BEGIN', ready=b'T')
                sql(owner, f'UPDATE {root} SET qty=0', 'UPDATE 3', ready=b'T')
                runner.restart_ours_after_crash(server, client)
                owner = Wire(client, server['sock'])
                sql(owner, scan, 'SELECT 2', durable, fields)
                sql(owner, f'SELECT id,qty FROM ONLY {permanent}', 'SELECT 1', durable[1:], fields)
                graph = (Path(server['dir']) / 'info' / '.inherits').read_text()
                assert f'{root}|{permanent}' in graph and '__tmp_' not in graph, graph
                sql(owner, f'CREATE TEMP TABLE {local}() INHERITS({root})', 'CREATE TABLE')
                sql(owner, f'INSERT INTO {local} VALUES (10,7)', 'INSERT 0 1')
                sql(owner, scan, 'SELECT 3', owner_rows, fields)
        print(f'{check.cases} checks passed for session-owned temporary inheritance.')
    finally:
        if server:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
