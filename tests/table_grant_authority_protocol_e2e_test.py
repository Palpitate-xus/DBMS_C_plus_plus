#!/usr/bin/env python3
"""A statement chooses one eligible grantor per table and reports excluded rights."""
import socket
import struct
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

    actor, route, full, other = ('authz_' + name for name in ('actor', 'route', 'full', 'other'))
    plain, recipient, leaf, blind = ('authz_' + name for name in ('plain', 'recipient', 'leaf', 'blind'))
    column_role, no_inherit = 'authz_column', 'authz_no_inherit'
    a, b, closed = ('authz_' + name for name in ('orders', 'shipments', 'closed'))

    def notice(is_grant, table, some=True):
        text = ('not all' if some else 'no') + ' privileges ' + ('were granted' if is_grant else 'could be revoked')
        return ('WARNING', '01007' if is_grant else '01006', f'{text} for "{table}"')

    def observe(statement, packets, tag, rows=None, state=None, warnings=(), ready=b'I'):
        nonlocal checks
        got, error, message, _, actual = runner.decode_wire_result(packets)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', ready)), (statement, actual, error, message)
        if rows is not None:
            assert got == rows, (statement, got, rows)
        seen = []
        frame_types = [kind for kind, _ in packets]
        for i, (kind, value) in enumerate(packets):
            if kind == b'N':
                assert value.endswith(b'\0\0'), value
                fields = {item[:1]: item[1:].decode() for item in value[:-2].split(b'\0')}
                assert b'C' not in frame_types[:i], (statement, packets)
                seen.append((fields.get(b'V', fields.get(b'S')), fields[b'C'], fields[b'M']))
        if warnings is not None:
            # PostgreSQL also walks the column ACLs on a whole-table REVOKE.
            # Compare table diagnostics exactly and check the extra reference
            # scope separately. This change does not implement column notices.
            columns = []
            if reference:
                columns = [item for item in seen if ' for column ' in item[2]]
                seen = [item for item in seen if item not in columns]
            assert seen == list(warnings), (statement, seen, warnings)
            if reference:
                expected_columns = []
                for severity, code, message in warnings:
                    if code != '01006':
                        continue
                    prefix, relation = message.rsplit(' for ', 1)
                    expected_columns.extend((severity, code, f'{prefix} for column "{column}" of relation {relation}')
                        for column in ('tableoid', 'cmax', 'xmax', 'cmin', 'xmin', 'ctid', 'n'))
                assert columns == expected_columns, (statement, columns, expected_columns)
        checks += 1

    def sql(statement, tag, rows=None, state=None, warnings=(), ready=b'I'):
        observe(statement, client.simple_query(sock, statement), tag, rows, state, warnings, ready)

    def execute(statement, tag, warnings):
        name = b'authz_result_' + str(checks).encode()
        sock.sendall(client.typed(b'P', name + b'\0' + statement.encode() + b'\0' + struct.pack('!H', 0)) +
                     client.typed(b'B', b'\0' + name + b'\0' + struct.pack('!HHH', 0, 0, 0)) +
                     client.typed(b'D', b'P\0') + client.typed(b'E', b'\0' + struct.pack('!I', 0)) +
                     client.typed(b'S'))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b'1', b'2', b'n', b'N', b'C', b'Z'], (statement, packets)
        observe(statement, packets, tag, warnings=warnings)

    def setrole(role):
        sql(f'SET ROLE {role}', 'SET')

    def reset():
        sql('RESET ROLE', 'RESET')

    def access(role, table, select, update):
        setrole(role)
        sql(f'SELECT n FROM {table}', 'SELECT 1' if select else None,
            [['1']] if select else None, None if select else '42501')
        sql(f'UPDATE {table} SET n=1', 'UPDATE 1' if update else None,
            state=None if update else '42501')
        reset()

    try:
        # Membership is keyed by role, recipient and grantor. A later error
        # must not leave the first recipient or first role with new rights.
        for name in ('team_read', 'team_write', 'team_a', 'team_b', 'team_c',
                     'team_d', 'team_admin', 'team_backup', 'team_leaf'):
            sql('CREATE ROLE ' + name, 'CREATE ROLE')
        sql('CREATE ROLE team_creator CREATEROLE', 'CREATE ROLE')
        sql('CREATE TABLE team_data(n integer)', 'CREATE TABLE')
        sql('INSERT INTO team_data VALUES (1)', 'INSERT 0 1')
        sql('GRANT SELECT ON team_data TO team_read', 'GRANT')
        sql('GRANT UPDATE ON team_data TO team_write', 'GRANT')
        for query, code in [
                ('GRANT team_read TO team_a,team_missing', '42704'),
                ('GRANT team_read,team_missing TO team_a,team_b', '42704'),
                ('GRANT team_read TO team_a,team_read', '0LP01'),
                ('GRANT team_read TO team_a,', '42601'),
                ('GRANT team_read TO team_a WITH ADMIN', '42601'),
                ('GRANT team_read TO team_a WITH ADMIN yes', '42601'),
                ('GRANT team_read TO team_a WITH GRANT OPTION', '42601'),
                ('GRANT team_read TO PUBLIC', '42704'),
                ('GRANT team_read TO team_a GRANTED BY team_b', '42501')]:
            sql(query, None, state=code)
        access('team_a', 'team_data', False, False)
        setrole('team_creator')
        sql('GRANT team_read TO team_a,team_b', None, state='42501')
        reset()
        sql('GRANT team_read,team_write TO team_a,team_b', 'GRANT ROLE')
        login = user if reference else 'alice'
        repeat = ('NOTICE', '00000', 'role "team_a" has already been granted membership '
                  f'in role "team_read" by role "{login}"')
        execute('GRANT team_read TO team_a,team_c', 'GRANT ROLE', [repeat])
        sql('GRANT team_read TO team_a,team_a', 'GRANT ROLE', warnings=[repeat, repeat])
        sql('GRANT team_a TO team_c,team_read', None, state='0LP01')
        sql('REVOKE team_read FROM team_b,team_missing', None, state='42704')
        sql('REVOKE team_read,team_read FROM team_a', None, state='XX000')
        access('team_a', 'team_data', True, True)
        access('team_b', 'team_data', True, True)
        access('team_c', 'team_data', True, False)
        missing = ('WARNING', '01000', 'role "team_c" has not been granted membership '
                   f'in role "team_write" by role "{login}"')
        sql('REVOKE team_write FROM team_b,team_c', 'REVOKE ROLE', warnings=[missing])
        access('team_b', 'team_data', True, False)
        sql('REVOKE team_read, team_write FROM team_a', 'REVOKE ROLE')
        access('team_a', 'team_data', False, False)
        sql('GRANT team_read TO team_admin,team_backup WITH ADMIN OPTION', 'GRANT ROLE')
        setrole('team_admin')
        sql('GRANT team_read,team_write TO team_a,team_d', None, state='42501')
        sql('GRANT team_read TO team_c,team_d WITH ADMIN TRUE', 'GRANT ROLE')
        reset()
        access('team_a', 'team_data', False, False)
        setrole('team_d')
        sql('GRANT team_read TO team_admin WITH ADMIN OPTION', None, state='0LP01')
        sql('GRANT team_read TO team_leaf', 'GRANT ROLE')
        reset()
        sql('REVOKE team_read FROM team_b,team_admin RESTRICT', None, state='2BP01')
        access('team_b', 'team_data', True, False)
        access('team_leaf', 'team_data', True, False)
        setrole('team_backup')
        sql('GRANT team_read TO team_d WITH ADMIN OPTION', 'GRANT ROLE')
        reset()
        sql('REVOKE ADMIN OPTION FOR team_read FROM team_admin CASCADE', 'REVOKE ROLE')
        access('team_admin', 'team_data', True, False)
        access('team_leaf', 'team_data', True, False)
        setrole('team_admin')
        sql('GRANT team_read TO team_a', None, state='42501')
        reset()
        sql('REVOKE team_read FROM team_backup CASCADE', 'REVOKE ROLE')
        access('team_leaf', 'team_data', False, False)
        access('team_d', 'team_data', False, False)
        access('team_c', 'team_data', True, False)
        sql('GRANT team_read TO team_a,team_b WITH ADMIN OPTION', 'GRANT ROLE')
        sql('GRANT team_read TO team_a,team_b WITH ADMIN FALSE', 'GRANT ROLE')
        setrole('team_a')
        sql('GRANT team_read TO team_leaf', None, state='42501')
        reset()

        sql('BEGIN READ ONLY', 'BEGIN', ready=b'T')
        sql('GRANT team_read TO team_leaf,team_d', None, state='25006', ready=b'E')
        sql('ROLLBACK', 'ROLLBACK')
        sql('CREATE ROLE team_root SUPERUSER', 'CREATE ROLE')
        setrole('team_root')
        sql('GRANT team_read TO team_a,team_d', 'GRANT ROLE', warnings=[repeat])
        sql('REVOKE team_read FROM team_a,team_d', 'REVOKE ROLE')
        reset()
        access('team_a', 'team_data', False, False)
        sql('CREATE ROLE "team,one"', 'CREATE ROLE')
        sql('GRANT team_read TO "team,one", team_leaf', 'GRANT ROLE')
        sql('REVOKE team_read FROM "team,one", team_leaf GRANTED BY CURRENT_USER', 'REVOKE ROLE')
        access('team_leaf', 'team_data', False, False)

        for role in (actor, route, full, other, plain, recipient, leaf, blind, column_role):
            sql(f'CREATE ROLE {role}', 'CREATE ROLE')
        sql(f'CREATE ROLE {no_inherit} NOINHERIT', 'CREATE ROLE')
        for table in (a, b, closed):
            sql(f'CREATE TABLE {table}(n integer)', 'CREATE TABLE')
            sql(f'INSERT INTO {table} VALUES (1)', 'INSERT 0 1')
        sql(f'GRANT SELECT ON {a} TO {actor} WITH GRANT OPTION', 'GRANT')
        sql(f'GRANT UPDATE ON {a} TO {other} WITH GRANT OPTION', 'GRANT')
        sql(f'GRANT {other} TO {actor}', 'GRANT ROLE')
        sql(f'GRANT SELECT ON {b} TO {actor} WITH GRANT OPTION', 'GRANT')
        sql(f'GRANT SELECT, UPDATE ON {b} TO {full} WITH GRANT OPTION', 'GRANT')
        sql(f'GRANT {route} TO {actor}', 'GRANT ROLE')
        sql(f'GRANT {full} TO {route}', 'GRANT ROLE')
        sql(f'GRANT SELECT ON {a} TO {plain}', 'GRANT')
        sql(f'GRANT SELECT(n) ON {a} TO {column_role} WITH GRANT OPTION', 'GRANT')
        sql(f'GRANT {full} TO {no_inherit}', 'GRANT ROLE')

        # No qualifying authority at all gets an error, not a warning.
        setrole(blind)
        sql(f'GRANT SELECT, UPDATE ON {a} TO {recipient}', None, state='42501')
        reset()
        setrole(column_role)
        sql(f'GRANT SELECT ON {a} TO {recipient}', None, state='42501')
        reset()
        setrole(no_inherit)
        sql(f'GRANT SELECT, UPDATE ON {b} TO {recipient}', None, state='42501')
        reset()
        # A table privilege is enough to issue the statement, but is not an
        # option to regrant it. Warnings have their own codes and severity.
        setrole(plain)
        sql(f'GRANT SELECT, UPDATE ON {a} TO {recipient}', 'GRANT', warnings=[notice(True, a, False)])
        sql(f'REVOKE SELECT, UPDATE ON {a} FROM {recipient}', 'REVOKE', warnings=[notice(False, a, False)])
        reset()
        access(recipient, a, False, False)

        setrole(actor)
        # These options belong to different roles. The actor wins the tie
        # with its own SELECT, rather than splicing it to another role's UPDATE.
        execute(f'GRANT SELECT, UPDATE ON {a} TO {recipient} WITH GRANT OPTION', 'GRANT', [notice(True, a)])
        # The indirect ancestor covers both privileges here and supplants the
        # actor's direct, partial option. A following revoke by that ancestor
        # verifies which grantor was actually stored.
        sql(f'GRANT SELECT, UPDATE ON {b} TO {recipient}', 'GRANT')
        reset()
        access(recipient, a, True, False)
        access(recipient, b, True, True)
        setrole(full)
        sql(f'REVOKE SELECT, UPDATE ON {b} FROM {recipient}', 'REVOKE')
        reset()
        access(recipient, b, False, False)

        setrole(recipient)
        sql(f'GRANT SELECT, UPDATE ON {a} TO {leaf}', 'GRANT', warnings=[notice(True, a)])
        reset()
        access(leaf, a, True, False)
        sql(f'GRANT UPDATE ON {a} TO {recipient}', 'GRANT')
        setrole(actor)
        sql(f'REVOKE GRANT OPTION FOR SELECT, UPDATE ON {a} FROM {recipient} CASCADE',
            'REVOKE', warnings=[notice(False, a)])
        reset()
        access(recipient, a, True, True)
        access(leaf, a, False, False)

        # The first table could be granted in part, but the second raises an
        # error. No part of the multi-table statement is applied.
        setrole(actor)
        sql(f'GRANT SELECT, UPDATE ON {a}, {closed} TO {leaf}', None, state='42501', warnings=None)
        reset()
        access(leaf, a, False, False)
        setrole(actor)
        sql(f'GRANT SELECT, UPDATE ON {a}, {b} TO {leaf}', 'GRANT', warnings=[notice(True, a)])
        reset()
        access(leaf, a, True, False)
        access(leaf, b, True, True)

        sql(f'REVOKE {full} FROM {route}', 'REVOKE ROLE')
        setrole(actor)
        sql(f'GRANT SELECT, UPDATE ON {b} TO {blind}', 'GRANT', warnings=[notice(True, b)])
        reset()
        access(blind, b, True, False)

        if not reference:
            sql('BEGIN', 'BEGIN', ready=b'T')
            sql(f'SET ROLE {actor}', 'SET', ready=b'T')
            sql(f'REVOKE SELECT, UPDATE ON {a} FROM {leaf}', 'REVOKE', warnings=[notice(False, a)], ready=b'T')
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
            access(leaf, a, True, False)
            access(blind, b, True, False)
        print(f'{checks} checks passed for table grant authority and notices.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
