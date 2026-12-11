#!/usr/bin/env python3
"""Keep indexed array values and their catalog declarations in the same transaction."""
import os
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field


def main():
    c = runner.load_protocol_client()
    server = None
    upgrade = os.environ.get('DBMS_ARRAY_REWRITE_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
    if '--reference18' in sys.argv:
        assert not upgrade
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        c.startup_reference(sock, user, database, password)
        runner.verify_reference_version(c, sock)
    else:
        if upgrade:
            runner.DBMS_MAIN = os.path.abspath(upgrade)
        server = runner.start_ours(c)
        sock = server['sock']

    table = 'arr_rewrite_v49'
    index = 'arr_rewrite_a_v49'
    target = f'ALTER TABLE {table} ALTER COLUMN a TYPE '
    first = "'[0:2]={1,NULL,3}'"
    second = "'[-1:0][4:5]={{9,NULL},{2,3}}'"
    wide = "'[-2:-1]={2147483648,-2147483649}'"
    initial = [['1', first[1:-1], '{keep}'], ['2', second[1:-1], '{stay}'],
               ['3', None, None], ['4', '{}', '{}']]
    later = initial + [['5', wide[1:-1], '{wide}']]

    def simple(statement, tag, rows=None, oids=None, error=None, tx=b'I'):
        packets = c.simple_query(sock, statement)
        values, state, message, _, actual, types = runner.decode_wire_result(packets, include_types=True)
        assert (state, actual, packets[-1]) == (error, tag, (b'Z', tx)), (statement, state, message, packets)
        if rows is not None:
            assert values == rows, (statement, values, rows)
        if oids is not None:
            assert types == oids, (statement, types, oids)
        return values

    def check_catalog(oid, tx=b'I', expected_index=None):
        table_now, index_now = map(int, simple(f"SELECT '{table}'::regclass::oid, '{index}'::regclass::oid", 'SELECT 1', tx=tx)[0])
        assert table_now == table_oid and table_now != index_now
        if expected_index is not None:
            assert index_now == expected_index, (expected_index, index_now)
        for relation in (table_now, index_now):
            simple(f"SELECT atttypid,attndims FROM pg_attribute WHERE attrelid={relation} AND attname='a'",
                   'SELECT 1', [[str(oid), '1']], [26, 21], tx=tx)
        return index_now

    def check_rows(rows, oid, tx=b'I'):
        simple(f'SELECT id,a,labels FROM {table} ORDER BY id', f'SELECT {len(rows)}', rows, [23, oid, 1015], tx=tx)
        array_type = {1007: 'integer[]', 1016: 'bigint[]', 1231: 'numeric[]'}[oid]
        simple(f'SELECT id FROM {table} WHERE a={first}::{array_type}', 'SELECT 1', [['1']], [23], tx=tx)

    def check_binary(oid, ids, tx=b'I'):
        send = c.typed
        query = f'SELECT a FROM {table} WHERE id IN ({",".join(map(str, ids))}) ORDER BY id'.encode()
        sock.sendall(send(b'P', b'\0' + query + b'\0\0\0') +
                     send(b'B', b'\0\0' + struct.pack('!HHHH', 0, 0, 1, 1)) + send(b'D', b'P\0') +
                     send(b'E', b'\0\0\0\0\0') + send(b'S', b''))
        packets = c.read_until_ready(sock)
        fields = c.row_description_fields([packets[2]])
        assert fields == [(b'a', table_oid, 2, oid, -1, -1, 1)], fields
        assert [kind for kind, _ in packets] == [b'1', b'2', b'T'] + [b'D'] * len(ids) + [b'C', b'Z'], packets
        scalar, fmt = (23, '!i') if oid == 1007 else (20, '!q')
        for (_, body), rid in zip(packets[3:-2], ids):
            if rid == 3:
                raw = None
            elif rid == 4:
                raw = struct.pack('!iii', 0, 0, scalar)
            else:
                bounds, values = ((0, (1, None, 3)) if rid == 1 else (-2, (2147483648, -2147483649)))
                raw = struct.pack('!iiiii', 1, int(None in values), scalar, len(values), bounds)
                raw += b''.join(binary_field(None if v is None else struct.pack(fmt, v)) for v in values)
            assert body == b'\0\1' + binary_field(raw), (rid, body, raw)
        assert packets[-2:] == [(b'C', f'SELECT {len(ids)}\0'.encode()), (b'Z', tx)], packets

    made = False
    try:
        simple(f'CREATE TABLE {table}(id integer PRIMARY KEY,a integer[],labels varchar(5)[])', 'CREATE TABLE')
        made = True
        simple(f'INSERT INTO {table} VALUES (1,{first},\'{{keep}}\'),(2,{second},\'{{stay}}\'),'
               "(3,NULL,NULL),(4,'{}','{}')", 'INSERT 0 4')
        simple(f'CREATE UNIQUE INDEX {index} ON {table}(a)', 'CREATE INDEX')
        table_oid = int(simple(f"SELECT '{table}'::regclass::oid", 'SELECT 1')[0][0])
        if upgrade:
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, c)
            sock = server['sock']
        original_index = check_catalog(1007)
        check_binary(1007, [1, 3, 4])

        simple('BEGIN', 'BEGIN', tx=b'T')
        simple('SAVEPOINT old_definition', 'SAVEPOINT', tx=b'T')
        simple(target + 'BIGINT[]', 'ALTER TABLE', tx=b'T')
        check_catalog(1016, tx=b'T')
        check_rows(initial, 1016, tx=b'T')
        simple('ROLLBACK TO old_definition', 'ROLLBACK', tx=b'T')
        check_catalog(1007, tx=b'T', expected_index=original_index)
        check_rows(initial, 1007, tx=b'T')
        simple('COMMIT', 'COMMIT')

        simple(target + 'BIGINT[]', 'ALTER TABLE')
        accepted_index = check_catalog(1016)
        simple(f'INSERT INTO {table} VALUES (5,{wide},\'{{wide}}\')', 'INSERT 0 1')
        simple(f'INSERT INTO {table} VALUES (6,{first},NULL)', None, error='23505')
        simple(target + 'INTEGER[]', None, error='22003')
        simple(target + 'NUMERIC(12,1)[], ALTER COLUMN labels TYPE VARCHAR(2)[]', None, error='22001')
        check_catalog(1016, expected_index=accepted_index)
        check_rows(later, 1016)
        check_binary(1016, [1, 3, 4, 5])

        if server:
            runner.restart_ours_after_crash(server, c)
            sock = server['sock']
            check_catalog(1016, expected_index=accepted_index)
            check_rows(later, 1016)
            simple('BEGIN', 'BEGIN', tx=b'T')
            simple(target + 'NUMERIC(12,1)[]', 'ALTER TABLE', tx=b'T')
            check_catalog(1231, tx=b'T')
            runner.restart_ours_after_crash(server, c)
            sock = server['sock']
            check_catalog(1016, expected_index=accepted_index)
            check_rows(later, 1016)
            check_binary(1016, [1, 3, 4, 5])
        print('Indexed array conversions, catalog, binary data and rollback verified.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                c.simple_query(sock, 'ROLLBACK')
                if made:
                    simple(f'DROP TABLE {table}', 'DROP TABLE')
            finally:
                sock.close()


if __name__ == '__main__':
    main()
