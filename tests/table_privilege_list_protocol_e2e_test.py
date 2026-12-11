#!/usr/bin/env python3
"""Check whole table privilege lists against actual reads and writes."""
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

    reader, helper, leaf = 'batch_acl_reader', 'batch_acl_helper', 'batch_acl_leaf'
    absent = 'batch_acl_not_here'
    first, second, untouched = ('public.batch_acl_orders', 'public."Batch,acl"',
                                'batch_acl_shadow.batch_acl_orders')
    tables = f'{first}, {second}'
    checks = 0

    def sql(statement, tag, rows=None, state=None, ready=b'I'):
        nonlocal checks
        packets = client.simple_query(sock, statement)
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (statement, actual, error, message)
        if rows is not None:
            assert got == rows, (statement, got, rows)
        checks += 1

    def access(role, table, visible, write=False):
        sql(f'SET ROLE {role}', 'SET')
        sql(f'SELECT n FROM {table}', 'SELECT 1' if visible else None,
            [['1']] if visible else None, None if visible else '42501')
        sql(f'UPDATE {table} SET n=1', 'UPDATE 1' if write else None,
            state=None if write else '42501')
        sql('RESET ROLE', 'RESET')

    def images():
        root = Path(server['dir']) / 'info'
        return {name: (root / name).read_bytes() if (root / name).is_file() else None
                for name in ('.permissions', '.grant_chain')}

    try:
        for role in (reader, helper, leaf):
            sql(f'CREATE ROLE {role}', 'CREATE ROLE')
        sql('CREATE SCHEMA batch_acl_shadow', 'CREATE SCHEMA')
        for role in (reader, helper):
            sql(f'GRANT USAGE ON SCHEMA batch_acl_shadow TO {role}', 'GRANT')
        for table in (first, second, untouched):
            sql(f'CREATE TABLE {table}(n integer)', 'CREATE TABLE')
            sql(f'INSERT INTO {table} VALUES (1)', 'INSERT 0 1')
        access(reader, first, False)

        sql(f'GRANT SELECT, UPDATE ON {tables} TO {reader}, {absent}', None, state='42704')
        sql(f'GRANT SELECT, UPDATE ON {first}, public.{absent} TO {reader}', None, state='42P01')
        access(reader, first, False)
        access(reader, second, False)

        sql(f'GRANT SELECT /* read */, UPDATE, INSERT, SELECT ON TABLE {tables} TO {reader}, {helper}', 'GRANT')
        for role in (reader, helper):
            access(role, first, True, True)
            access(role, second, True, True)
            access(role, untouched, False)
        sql(f'SET ROLE {reader}', 'SET')
        sql(f'INSERT INTO {second} VALUES (2)', 'INSERT 0 1')
        sql('RESET ROLE', 'RESET')
        sql(f'DELETE FROM {second} WHERE n=2', 'DELETE 1')
        sql(f'REVOKE UPDATE, SELECT ON {tables} FROM {reader}, {absent}', None, state='42704')
        access(reader, first, True, True)
        sql(f'REVOKE UPDATE ON TABLE {tables} FROM {reader}, {helper} RESTRICT', 'REVOKE')
        access(reader, first, True)
        access(helper, second, True)
        sql(f'REVOKE SELECT, UPDATE, INSERT ON TABLE {tables} FROM {reader}, {helper}', 'REVOKE')
        access(reader, first, False)

        sql(f'GRANT SELECT, UPDATE ON {tables} TO PUBLIC', 'GRANT')
        access(leaf, first, True, True)
        sql(f'GRANT SELECT, UPDATE ON {first} TO PUBLIC WITH GRANT OPTION', None, state='0LP01')
        sql(f'REVOKE SELECT, UPDATE ON {tables} FROM PUBLIC', 'REVOKE')
        access(leaf, first, False)

        sql(f'SET ROLE {leaf}', 'SET')
        sql(f'GRANT SELECT, UPDATE ON {tables} TO {reader}', None, state='42501')
        sql('RESET ROLE', 'RESET')
        sql(f'GRANT SELECT, UPDATE ON {tables} TO {reader} WITH GRANT OPTION', 'GRANT')
        sql(f'SET ROLE {reader}', 'SET')
        sql(f'GRANT SELECT, UPDATE ON {tables} TO {helper} WITH GRANT OPTION', 'GRANT')
        sql('RESET ROLE', 'RESET')
        sql(f'SET ROLE {helper}', 'SET')
        sql(f'GRANT SELECT, UPDATE ON {tables} TO {leaf}', 'GRANT')
        sql('RESET ROLE', 'RESET')
        access(leaf, second, True, True)
        sql(f'GRANT DELETE ON {tables} TO {reader}', 'GRANT')
        before = None if reference else images()
        sql(f'REVOKE DELETE, UPDATE ON {tables} FROM {reader} RESTRICT', None, state='2BP01')
        if before is not None:
            assert images() == before, 'a rejected privilege list changed metadata'
        sql(f'SET ROLE {reader}', 'SET')
        sql(f'DELETE FROM {first}', 'DELETE 1')
        sql(f'INSERT INTO {first} VALUES (1)', None, state='42501')
        sql('RESET ROLE', 'RESET')
        sql(f'INSERT INTO {first} VALUES (1)', 'INSERT 0 1')
        sql(f'REVOKE GRANT OPTION FOR SELECT, UPDATE ON {tables} FROM {reader} CASCADE', 'REVOKE')
        access(reader, first, True, True)
        access(helper, first, False)
        access(leaf, second, False)

        sql('BEGIN', 'BEGIN', ready=b'T')
        sql(f'GRANT SELECT, UPDATE ON {tables} TO {helper}', 'GRANT', ready=b'T')
        sql('SAVEPOINT rights', 'SAVEPOINT', ready=b'T')
        sql(f'REVOKE SELECT, UPDATE ON {tables} FROM {reader}, {helper}', 'REVOKE', ready=b'T')
        sql('ROLLBACK TO SAVEPOINT rights', 'ROLLBACK', ready=b'T')
        sql(f'SET ROLE {helper}', 'SET', ready=b'T')
        sql(f'SELECT n FROM {second}', 'SELECT 1', [['1']], ready=b'T')
        sql('RESET ROLE', 'RESET', ready=b'T')
        sql('COMMIT', 'COMMIT')
        access(helper, second, True, True)
        sql('BEGIN', 'BEGIN', ready=b'T')
        sql(f'REVOKE SELECT, UPDATE ON {tables} FROM {helper}', 'REVOKE', ready=b'T')
        sql('ROLLBACK', 'ROLLBACK')
        access(helper, second, True, True)
        sql('BEGIN READ ONLY', 'BEGIN', ready=b'T')
        sql(f'REVOKE SELECT, UPDATE ON {tables} FROM {helper}', None, state='25006', ready=b'E')
        sql('ROLLBACK', 'ROLLBACK')
        access(helper, second, True, True)

        if not reference:
            before = images()
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'REVOKE SELECT, UPDATE ON {tables} FROM {helper}', 'REVOKE', ready=b'T')
            sql(f'GRANT SELECT, UPDATE ON {tables} TO {leaf}', 'GRANT', ready=b'T')
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            assert images() == before, 'recovery must restore both ACL and grant-chain bytes'
            access(helper, second, True, True)
            access(leaf, second, False)
        print(f'{checks} checks passed for table privilege lists.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
