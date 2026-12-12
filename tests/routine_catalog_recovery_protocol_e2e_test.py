#!/usr/bin/env python3
"""Verify committed function files and catalog rows after immediate process loss."""
import csv
import hashlib
import socket
import struct
import sys
from pathlib import Path

from compat import pg_diff_runner as runner


def catalog_rows(server, name):
    path = Path(server['dir']) / 'info/pg_catalog/pg_proc.cat'
    with path.open(newline='') as catalog:
        return sorted(
            (int(row[1]), int(row[3]), bytes.fromhex(row[-2]).decode().strip())
            for row in csv.reader(catalog)
            if row and row[0] == 'P3' and row[2] == name.encode().hex()
        )


def exercise(client, sock, server, extended):
    checks = 0

    def check(sql, tag, rows=None, oids=None, state=None, ready=b'I'):
        nonlocal checks
        if extended:
            sock.sendall(
                client.typed(b'P', b'\0' + sql.encode() + b'\0\0\0') +
                client.typed(b'B', b'\0' * 8) +
                client.typed(b'D', b'P\0') +
                client.typed(b'E', b'\0' + struct.pack('!I', 0)) +
                client.typed(b'S')
            )
            packets = client.read_until_ready(sock)
        else:
            packets = client.simple_query(sock, sql)
        result = runner.decode_wire_result(packets, include_types=True)
        assert (result[1], result[4], packets[-1]) == (state, tag, (b'Z', ready)), (sql, result)
        if rows is not None:
            assert (result[0], result[5]) == (rows, oids), (sql, result)
        checks += 1

    def crash(before_restart=None):
        nonlocal sock
        if server is not None:
            # No intervening SQL command is permitted to publish the catalog
            # after the response we are checking.
            runner.restart_ours_after_crash(server, client, before_restart)
            sock = server['sock']

    def rows(name, bodies):
        if server is None:
            return []
        actual = catalog_rows(server, name)
        assert sorted(row[2] for row in actual) == sorted(bodies), (name, actual, bodies)
        return actual

    suffix = 'extended' if extended else 'simple'
    original = 'routine_durable_' + suffix
    renamed = 'routine_renamed_' + suffix
    destination = 'routine_destination_' + suffix
    moved = f'{destination}.{renamed}'
    original_body, replacement_body = 'SELECT x + 1', 'SELECT x + 4'
    bigint_body = 'SELECT 9000000000::bigint'

    def definition(name, argument, result, body, replace=False):
        verb = 'CREATE OR REPLACE' if replace else 'CREATE'
        return f'{verb} FUNCTION {name}(x {argument}) RETURNS {result} LANGUAGE sql AS $$ {body} $$'

    def scalar(name, value, argument='3', oid=23, ready=b'I'):
        check(f'SELECT {name}({argument}) AS v', 'SELECT 1', [[str(value)]], [oid], ready=ready)

    check(definition(original, 'integer', 'integer', original_body), 'CREATE FUNCTION')
    crash()
    initial = rows(original, [original_body])
    scalar(original, 4)
    check(definition(original, 'bigint', 'bigint', bigint_body), 'CREATE FUNCTION')
    check(definition(original, 'integer', 'integer', replacement_body, True), 'CREATE FUNCTION')
    crash()
    current = rows(original, [replacement_body, bigint_body])
    if server is not None:
        assert next(row[:2] for row in current if row[2] == replacement_body) == initial[0][:2]
    scalar(original, 7)
    scalar(original, 9000000000, '3::bigint', 20)

    check(f'CREATE SCHEMA {destination}', 'CREATE SCHEMA')
    check(f'ALTER FUNCTION {original}(integer) RENAME TO {renamed}', 'ALTER FUNCTION')
    crash()
    rows(original, [bigint_body])
    renamed_rows = rows(renamed, [replacement_body])
    if server is not None:
        assert renamed_rows[0][:2] == initial[0][:2]
    scalar(renamed, 7)
    check(f'ALTER FUNCTION {renamed}(integer) SET SCHEMA {destination}', 'ALTER FUNCTION')
    crash()
    moved_rows = rows(renamed, [replacement_body])
    if server is not None:
        assert moved_rows[0][0] == initial[0][0] and moved_rows[0][1] != initial[0][1]
    scalar(moved, 7)

    check('BEGIN', 'BEGIN', ready=b'T')
    check('SAVEPOINT before_routine_changes', 'SAVEPOINT', ready=b'T')
    check(f'ALTER FUNCTION {moved}(integer) RENAME TO routine_rolled_back', 'ALTER FUNCTION', ready=b'T')
    check(f'DROP FUNCTION {original}(bigint)', 'DROP FUNCTION', ready=b'T')
    check('ROLLBACK TO before_routine_changes', 'ROLLBACK', ready=b'T')
    check('COMMIT', 'COMMIT')
    crash()
    rows(original, [bigint_body])
    rows(renamed, [replacement_body])
    rows('routine_rolled_back', [])
    scalar(moved, 7)

    check('BEGIN', 'BEGIN', ready=b'T')
    check(definition(moved, 'integer', 'integer', 'SELECT 99', True), 'CREATE FUNCTION', ready=b'T')
    check(f'DROP FUNCTION {original}(bigint)', 'DROP FUNCTION', ready=b'T')
    if server is None:
        check('ROLLBACK', 'ROLLBACK')
    else:
        crash()
    rows(original, [bigint_body])
    rows(renamed, [replacement_body])
    scalar(moved, 7)
    scalar(original, 9000000000, '3::bigint', 20)

    check(f'DROP FUNCTION {moved}(integer)', 'DROP FUNCTION')
    crash()
    rows(renamed, [])
    check(f'SELECT {moved}(3)', None, state='42883')
    check(f'DROP FUNCTION IF EXISTS {original}(integer)', 'DROP FUNCTION')
    check(f'DROP FUNCTION {original}(bigint), {moved}(integer)', None, state='42883')
    scalar(original, 9000000000, '3::bigint', 20)
    check(definition(moved, 'integer', 'integer', replacement_body), 'CREATE FUNCTION')
    check(f'DROP FUNCTION {original}(bigint), {moved}(integer)', 'DROP FUNCTION')
    crash()
    rows(original, [])
    rows(renamed, [])
    check(f'SELECT {original}(3::bigint)', None, state='42883')
    check(f'DROP SCHEMA {destination}', 'DROP SCHEMA')

    if server is not None:
        legacy = 'routine_legacy_' + suffix
        path = Path(server['dir']) / f'info/.funcs/{legacy}.func'
        original_bytes = b'PARAMS2:1:x7:integer\nSELECT 7\ni\nsql\nRETURNS:integer\nSTRICT:0\n'
        path.write_bytes(original_bytes)
        scalar(legacy, 7)
        check(definition(legacy, 'bigint', 'bigint', bigint_body), 'CREATE FUNCTION')
        assert path.read_bytes() == original_bytes
        check(definition(legacy, 'integer', 'integer', replacement_body, True), 'CREATE FUNCTION')
        crash()
        assert not path.exists()
        rows(legacy, [replacement_body, bigint_body])
        scalar(legacy, 7)
        check(f'DROP FUNCTION {legacy}(integer)', 'DROP FUNCTION')
        crash()
        rows(legacy, [bigint_body])
        scalar(legacy, 9000000000, '3::bigint', 20)
        check(f'DROP FUNCTION {legacy}(bigint)', 'DROP FUNCTION')
        exercise_old_catalog(check, scalar, crash, server, suffix)
    print('ROUTINE_CATALOG_RECOVERY', suffix, checks, 'PASS', flush=True)


def exercise_old_catalog(check, scalar, crash, server, suffix):
    missing = f'routine_missing_catalog_row_{suffix}'
    shared = f'routine_shared_catalog_oid_{suffix}'
    keeper = f'routine_valid_catalog_row_{suffix}'
    stale = f'routine_stale_catalog_body_{suffix}'
    linked = f'routine_unresolved_catalog_dependency_{suffix}'
    renamed = f'routine_refreshed_catalog_body_{suffix}'
    for name, value in [(missing, 11), (shared, 22), (keeper, 33), (linked, 44)]:
        check(f'CREATE FUNCTION {name}(x integer) RETURNS integer LANGUAGE sql AS $$ SELECT {value} $$',
              'CREATE FUNCTION')
    check(f'CREATE FUNCTION {missing}(x bigint) RETURNS bigint LANGUAGE sql AS $$ SELECT x $$',
          'CREATE FUNCTION')
    check(f'CREATE FUNCTION {stale}(x integer) RETURNS integer LANGUAGE sql IMMUTABLE STRICT '
          'AS $$ SELECT x + 19 $$', 'CREATE FUNCTION')
    missing_rows = {body: (oid, space, body) for oid, space, body in catalog_rows(server, missing)}
    old_oid = missing_rows['SELECT 11'][0]
    shared_oid = catalog_rows(server, shared)[0][0]
    keeper_row, = catalog_rows(server, keeper)
    keeper_oid = keeper_row[0]
    linked_oid = catalog_rows(server, linked)[0][0]
    stale_row, = catalog_rows(server, stale)
    stale_oid = stale_row[0]
    database = Path(server['dir']) / 'info'

    def catalog_faults():
        catalog = database / 'pg_catalog'
        proc = catalog / 'pg_proc.cat'
        rows = []
        for line in proc.read_text().splitlines(keepends=True):
            fields = line.split(',')
            if fields[0] == 'P3':
                oid = int(fields[1])
                if oid in (old_oid, shared_oid, linked_oid):
                    continue
                if oid == stale_oid:
                    fields[12], fields[14] = '0', 'v'
                    fields[-2] = '"' + b'SELECT 0'.hex() + '"'
                    line = ','.join(fields)
            rows.append(line)
        proc.write_text(''.join(rows))
        depend = catalog / 'pg_depend.cat'
        omitted = {f'1255,{oid}' for oid in (old_oid, shared_oid)}
        depend.write_text(''.join(line for line in depend.read_text().splitlines(keepends=True)
                                  if ','.join(line.split(',', 2)[:2]) not in omitted))

        # A historical allocator could reuse an OID before the routine's
        # first catalog publication advanced its durable counter.
        file, = (database / '.funcs/.v3' / b'public'.hex() / shared.encode().hex()).glob('*.func')
        payload = bytearray(file.read_bytes()[:-32])
        prefix = b'DBMS_ROUTINE_V3\n'
        assert payload.startswith(prefix)
        offset = len(prefix)
        for _ in range(2):  # encoded schema and name
            offset += 4 + struct.unpack_from('!I', payload, offset)[0]
        assert struct.unpack_from('!I', payload, offset)[0] == shared_oid
        struct.pack_into('!I', payload, offset, keeper_oid)
        file.write_bytes(payload + hashlib.sha256(payload).digest())

    crash(catalog_faults)
    check(f'DROP FUNCTION {missing}(integer), {linked}(integer)', None, state='58030')
    scalar(missing, 11)
    check(f'ALTER FUNCTION {shared}(integer) RENAME TO unreachable', None, state='58030')
    scalar(shared, 22)
    scalar(keeper, 33)
    assert catalog_rows(server, keeper) == [keeper_row]
    check(f'DROP FUNCTION {linked}(integer)', None, state='58030')
    scalar(linked, 44)
    check(f'DROP FUNCTION {shared}(integer)', 'DROP FUNCTION')
    check(f'DROP FUNCTION {missing}(integer)', 'DROP FUNCTION')
    check(f'ALTER FUNCTION {stale}(integer) RENAME TO {renamed}', 'ALTER FUNCTION')
    crash()
    scalar(missing, 3, '3::bigint', 20)
    check(f'DROP FUNCTION {missing}(integer)', None, state='42883')
    check(f'DROP FUNCTION {shared}(integer)', None, state='42883')
    assert catalog_rows(server, missing) == [missing_rows['SELECT x']]
    assert catalog_rows(server, renamed) == [stale_row]
    assert catalog_rows(server, keeper) == [keeper_row]
    path = database / 'pg_catalog/pg_proc.cat'
    with path.open(newline='') as catalog:
        row, = (row for row in csv.reader(catalog) if row and row[0] == 'P3' and int(row[1]) == stale_oid)
        assert (row[12], row[14]) == ('1', 'i')
    scalar(renamed, 22)
    check(f'DROP FUNCTION {renamed}(integer), {missing}(bigint), {keeper}(integer)', 'DROP FUNCTION')


def main():
    reference = sys.argv[1:] == ['--reference18']
    assert not sys.argv[1:] or reference
    client = runner.load_protocol_client()
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as sock:
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
            for extended in (False, True):
                exercise(client, sock, None, extended)
    else:
        server = runner.start_ours(client)
        try:
            for extended in (False, True):
                exercise(client, server['sock'], server, extended)
        finally:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
