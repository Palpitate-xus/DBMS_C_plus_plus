#!/usr/bin/env python3
"""Delegate TRUNCATE without delegating DELETE or ownership of sequences."""
from pathlib import Path
import socket
import sys

from compat import pg_diff_runner as runner


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None if reference else runner.start_ours(client)
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        sock = server['sock']
    checks = 0

    def peer():
        if reference:
            second = socket.create_connection((host, port), timeout=runner.wire_timeout())
            client.startup_reference(second, user, database, password)
        else:
            second = socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout())
            client.startup(second, 'alice', 'info')
        return second
    cleaner, role, delegate, deleting = ('clear_acl_' + name for name in ('cleaner', 'operator', 'delegate', 'deleting'))
    parent, child = 'clear_acl_parent', 'clear_acl_child'
    orders, items, shipments = ('clear_acl_' + name for name in ('orders', 'items', 'shipments'))
    shadow_orders, shadow_items = f'clear_acl_shadow.{orders}', f'clear_acl_shadow.{items}'
    serial, defaults, no_default = ('clear_acl_' + name for name in ('numbers', 'default', 'no_default'))

    def sql(statement, tag, rows=None, state=None, ready=b'I', connection=None):
        nonlocal checks
        packets = client.simple_query(connection or sock, statement)
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (statement, actual, error, message)
        if rows is not None:
            assert got == rows, (statement, got, rows)
        checks += 1

    def setrole(name, ready=b'I'):
        sql(f'SET ROLE {name}', 'SET', ready=ready)

    def reset(ready=b'I'):
        sql('RESET ROLE', 'RESET', ready=ready)

    def ids(table, expected, ready=b'I'):
        sql(f'SELECT id FROM {table} ORDER BY id', f'SELECT {len(expected)}',
            [[str(n)] for n in expected], ready=ready)

    try:
        for grantee in (cleaner, role, delegate, deleting):
            sql(f'CREATE ROLE {grantee}', 'CREATE ROLE')
        sql(f'GRANT {role} TO {cleaner}', 'GRANT ROLE')
        sql(f'CREATE TABLE {parent}(id int PRIMARY KEY)', 'CREATE TABLE')
        sql(f'CREATE TABLE {child}() INHERITS ({parent})', 'CREATE TABLE')
        sql(f'INSERT INTO {parent} VALUES (1)', 'INSERT 0 1')
        sql(f'INSERT INTO {child} VALUES (2)', 'INSERT 0 1')
        sql(f'GRANT DELETE ON {parent} TO {deleting}', 'GRANT')
        setrole(deleting)
        sql(f'TRUNCATE {parent}', None, state='42501')
        reset()

        sql(f'GRANT TRUNCATE ON {parent} TO {role}', 'GRANT')
        setrole(cleaner)
        sql(f'SELECT id FROM {parent}', None, state='42501')
        sql(f'DELETE FROM ONLY {parent}', None, state='42501')
        sql(f'TRUNCATE {child}', None, state='42501')
        sql(f'TRUNCATE {parent}, {child}', None, state='42501')
        reset()
        ids(parent, [1, 2])
        setrole(cleaner)
        sql(f'TRUNCATE ONLY {parent}', 'TRUNCATE TABLE')
        reset()
        ids(parent, [2])
        setrole(cleaner)
        sql(f'TRUNCATE {parent}', 'TRUNCATE TABLE')
        reset()
        ids(parent, [])
        ids(child, [])

        with peer() as second:
            sql(f'CREATE TEMP TABLE clear_acl_local() INHERITS ({parent})', 'CREATE TABLE', connection=second)
            sql('INSERT INTO clear_acl_local VALUES (7)', 'INSERT 0 1', connection=second)
            sql(f'INSERT INTO {parent} VALUES(3)', 'INSERT 0 1')
            setrole(cleaner)
            sql(f'TRUNCATE {parent}', 'TRUNCATE TABLE')
            reset()
            sql('SELECT id FROM clear_acl_local', 'SELECT 1', [['7']], connection=second)
            sql(f'SELECT id FROM ONLY {parent}', 'SELECT 0', [])

        sql(f'CREATE TABLE {orders}(id int PRIMARY KEY)', 'CREATE TABLE')
        sql(f'CREATE TABLE {items}(id int PRIMARY KEY, parent_id int REFERENCES {orders}(id))', 'CREATE TABLE')
        sql(f'CREATE TABLE {shipments}(id int PRIMARY KEY, parent_id int REFERENCES {items}(id))', 'CREATE TABLE')
        sql(f'INSERT INTO {orders} VALUES (1)', 'INSERT 0 1')
        sql(f'INSERT INTO {items} VALUES (2,1)', 'INSERT 0 1')
        sql(f'INSERT INTO {shipments} VALUES (3,2)', 'INSERT 0 1')
        sql('CREATE SCHEMA clear_acl_shadow', 'CREATE SCHEMA')
        sql(f'CREATE TABLE {shadow_orders}(id int PRIMARY KEY)', 'CREATE TABLE')
        sql(f'CREATE TABLE {shadow_items}(id int PRIMARY KEY, parent_id int REFERENCES {shadow_orders}(id))', 'CREATE TABLE')
        sql(f'INSERT INTO {shadow_orders} VALUES (10)', 'INSERT 0 1')
        sql(f'INSERT INTO {shadow_items} VALUES (11,10)', 'INSERT 0 1')
        sql(f'GRANT SELECT, TRUNCATE ON TABLE {orders} TO {role}', 'GRANT')
        setrole(cleaner)
        sql(f'TRUNCATE {orders} RESTRICT', None, state='0A000')
        sql(f'TRUNCATE {orders} CASCADE', None, state='42501')
        reset()
        sql(f'GRANT TRUNCATE ON {items} TO {role}', 'GRANT')
        setrole(cleaner)
        sql(f'TRUNCATE {orders} CASCADE', None, state='42501')
        reset()
        ids(orders, [1])
        ids(items, [2])
        ids(shipments, [3])
        sql(f'GRANT TRUNCATE ON {shipments} TO {role}', 'GRANT')

        sql('BEGIN', 'BEGIN', ready=b'T')
        sql('SAVEPOINT before_clear', 'SAVEPOINT', ready=b'T')
        setrole(cleaner, b'T')
        sql(f'TRUNCATE {orders} CASCADE', 'TRUNCATE TABLE', ready=b'T')
        reset(b'T')
        ids(orders, [], b'T')
        ids(items, [], b'T')
        ids(shipments, [], b'T')
        sql('ROLLBACK TO SAVEPOINT before_clear', 'ROLLBACK', ready=b'T')
        sql('COMMIT', 'COMMIT')
        ids(orders, [1])
        ids(items, [2])
        ids(shipments, [3])
        setrole(cleaner)
        sql(f'TRUNCATE {orders} CASCADE', 'TRUNCATE TABLE')
        reset()
        ids(orders, [])
        ids(items, [])
        ids(shipments, [])
        ids(shadow_orders, [10])
        ids(shadow_items, [11])

        sql(f'CREATE TABLE {serial}(id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY)', 'CREATE TABLE')
        sql(f'INSERT INTO {serial} DEFAULT VALUES RETURNING id', 'INSERT 0 1', [['1']])
        sql(f'ALTER TABLE {serial} ENABLE ROW LEVEL SECURITY', 'ALTER TABLE')
        sql(f'GRANT TRUNCATE ON {serial} TO {role} WITH GRANT OPTION', 'GRANT')
        setrole(cleaner)
        sql(f'TRUNCATE {serial} RESTART IDENTITY', None, state='42501')
        sql(f'GRANT TRUNCATE ON {serial} TO {delegate}', 'GRANT')
        reset()
        ids(serial, [1])
        setrole(delegate)
        sql(f'TRUNCATE {serial} CONTINUE IDENTITY', 'TRUNCATE TABLE')
        reset()
        sql(f'INSERT INTO {serial} DEFAULT VALUES RETURNING id', 'INSERT 0 1', [['2']])
        sql(f'REVOKE GRANT OPTION FOR TRUNCATE ON {serial} FROM {role} RESTRICT', None, state='2BP01')
        sql(f'REVOKE GRANT OPTION FOR TRUNCATE ON {serial} FROM {role} CASCADE', 'REVOKE')
        setrole(delegate)
        sql(f'TRUNCATE {serial}', None, state='42501')
        reset()
        ids(serial, [2])
        setrole(cleaner)
        sql(f'TRUNCATE {serial}', 'TRUNCATE TABLE')
        reset()
        sql(f'TRUNCATE {serial} RESTART IDENTITY', 'TRUNCATE TABLE')
        sql(f'INSERT INTO {serial} DEFAULT VALUES RETURNING id', 'INSERT 0 1', [['1']])

        sql(f'ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT TRUNCATE ON TABLES TO {role}', 'ALTER DEFAULT PRIVILEGES')
        sql(f'CREATE TABLE {defaults}(id int)', 'CREATE TABLE')
        sql(f'ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE TRUNCATE ON TABLES FROM {role}', 'ALTER DEFAULT PRIVILEGES')
        sql(f'CREATE TABLE {no_default}(id int)', 'CREATE TABLE')
        sql(f'INSERT INTO {defaults} VALUES (8)', 'INSERT 0 1')
        sql(f'INSERT INTO {no_default} VALUES (9)', 'INSERT 0 1')
        setrole(cleaner)
        sql(f'TRUNCATE {defaults}', 'TRUNCATE TABLE')
        sql(f'TRUNCATE {no_default}', None, state='42501')
        reset()
        ids(defaults, [])
        ids(no_default, [9])

        if not reference:
            # A broken FK source definition must not look like no incoming
            # references. The operation must leave the target intact.
            broken = Path(server['dir']) / 'info' / (no_default + '.stc')
            original = broken.read_bytes()
            broken.write_bytes(original[:4])
            try:
                sql(f'TRUNCATE {serial}', None, state='XX001')
            finally:
                broken.write_bytes(original)
            ids(serial, [1])
            sql('BEGIN', 'BEGIN', ready=b'T')
            setrole(cleaner, b'T')
            sql(f'TRUNCATE {serial}', 'TRUNCATE TABLE', ready=b'T')
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            ids(serial, [1])
            ids(orders, [])
            ids(items, [])
            ids(shipments, [])
            ids(shadow_orders, [10])
            ids(shadow_items, [11])
            setrole(cleaner)
            sql(f'TRUNCATE {serial}', 'TRUNCATE TABLE')
            reset()
            ids(serial, [])
        print(f'{checks} checks passed for TRUNCATE privileges and dependency checks.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
