#!/usr/bin/env python3
"""Read individual named records from stored arrays without losing their types."""
import os
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4, record_text


def main():
    client = runner.load_protocol_client()
    server = None
    upgrade = os.environ.get('DBMS_RECORD_ARRAY_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
    if '--reference18' in sys.argv:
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

    made = []
    row_table = 'stored_arr_v48'
    type_name = 'arr_item_v48'
    other = f'arr_alt_v48.{type_name}'
    note = '  café, "slot"\\  '
    note_sql = "'  café, \"slot\"' || chr(92) || '  '"

    def sql(query, tag=None, rows=None, oids=None, state=None, tx=b'I'):
        packets = client.simple_query(sock, query)
        result, error, message, _, actual, types = runner.decode_wire_result(packets, include_types=True)
        assert (actual, error, packets[-1]) == (tag, state, (b'Z', tx)), (query, actual, error, message, packets)
        if rows is not None:
            assert result == rows, (query, result, rows)
        if oids is not None:
            assert types == oids, (query, types, oids)
        return result

    def create(kind, name, rest=''):
        sql(f'CREATE {kind} {name} {rest}', f'CREATE {kind}')
        made.append((kind, name))

    def binary(query, fields, expected):
        send = client.typed
        sock.sendall(send(b'P', b'\0' + query.encode() + b'\0\0\0') +
                     send(b'B', b'\0\0' + struct.pack('!HHHH', 0, 0, 1, 1)) + send(b'D', b'P\0') +
                     send(b'E', b'\0\0\0\0\0') + send(b'S', b''))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b'1', b'2', b'T'] + [b'D'] * len(expected) + [b'C', b'Z'], packets
        assert client.row_description_fields([packets[2]]) == fields, packets
        for (_, body), cells in zip(packets[3:-2], expected):
            wanted = struct.pack('!H', len(cells)) + b''.join(binary_field(cell) for cell in cells)
            assert body == wanted, (body, wanted)
        assert packets[-2:] == [(b'C', f'SELECT {len(expected)}\0'.encode()), (b'Z', b'I')], packets

    try:
        create('SCHEMA', 'arr_alt_v48')
        create('TYPE', f'public.{type_name}', 'AS (i integer, kept text)')
        create('TYPE', other, 'AS (kept integer, i text)')
        create('TABLE', row_table, f'(k int PRIMARY KEY, parts {type_name}[], alt {other}[])')
        create('TYPE', 'arr_wrapper_v48', f'AS (parts {type_name}[])')
        create('TABLE', 'arr_wrapped_v48', '(k int PRIMARY KEY, p arr_wrapper_v48)')
        identities = (f"SELECT '{type_name}'::regtype::oid,'{other}'::regtype::oid,"
                      f"'{type_name}[]'::regtype::oid,'{other}[]'::regtype::oid")
        item_oid, alt_oid, array_oid, alt_array_oid = map(int, sql(identities, 'SELECT 1')[0])
        assert len({item_oid, alt_oid, array_oid, alt_array_oid}) == 4

        item_sql = f'ROW(7,{note_sql})::{type_name}'
        sql(f'INSERT INTO {row_table} VALUES (1,ARRAY[{item_sql},NULL,ROW(NULL,NULL)::{type_name}],'
            f'ARRAY[ROW(96,\'other\')::{other}]),(2,NULL,NULL),(3,\'{{}}\',\'{{}}\')', 'INSERT 0 3')
        sql(f'''INSERT INTO {row_table}(k,parts) VALUES
             (4,'[-1:0][3:4]={{{{"(21,top-left)",NULL}},{{"(31,bottom-left)","(32,bottom-right)"}}}}')''', 'INSERT 0 1')
        six_axes = '[-1:-1][0:0][3:3][9:9][-7:-7][2:3]={{{{{{"(2,left)","(3,right)"}}}}}}'
        sql(f"INSERT INTO {row_table}(k,parts) VALUES (5,'{six_axes}')", 'INSERT 0 1')
        sql(f"INSERT INTO arr_wrapped_v48 VALUES (1,ROW(ARRAY[{item_sql}])::arr_wrapper_v48)", 'INSERT 0 1')

        if upgrade:
            server['process'].args[0] = destination
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']

        def check_catalog():
            sql(f"SELECT attname,atttypid,attndims FROM pg_attribute WHERE attrelid='{row_table}'::regclass "
                'AND attnum>1 ORDER BY attnum', 'SELECT 2',
                [['parts', str(item_oid if upgrade else array_oid), '1'],
                 ['alt', str(alt_oid if upgrade else alt_array_oid), '1']])

        select = f'SELECT parts[1] AS first,(parts[1]).kept AS note,(alt[1]).kept AS other FROM {row_table} WHERE k<=3 ORDER BY k'
        first = record_text('7', note)

        def check_values():
            sql(select, 'SELECT 3', [[first, note, '96'], [None, None, None], [None, None, None]], [item_oid, 25, 23])
            sql(f'SELECT parts[2],parts[3],(parts[3]).i,(parts[NULL]).i,(parts[20]).i FROM {row_table} WHERE k=1',
                'SELECT 1', [[None, '(,)', None, None, None]], [item_oid, item_oid, 23, 23, 23])
            sql(f'SELECT (parts[-1][3]).kept,(parts[0][4]).i,(parts[-1][4]).i,parts[0] FROM {row_table} WHERE k=4',
                'SELECT 1', [['top-left', '32', None, None]], [25, 23, 23, item_oid])
            sql(f'SELECT (parts[-1][0][3][9][-7][3]).kept,(parts[-1][0][3][9][-7][4]).kept,'
                f'parts[-1][0][3][9][-7] FROM {row_table} WHERE k=5', 'SELECT 1', [['right', None, None]],
                [25, 25, item_oid])
            sql(f'SELECT (q.parts[1]).kept FROM (SELECT parts FROM {row_table} WHERE k=1) q', 'SELECT 1', [[note]], [25])
            sql(f'SELECT ((parts[1:2])[1]).kept FROM {row_table} WHERE k=1', 'SELECT 1', [[note]], [25])
            sql('SELECT (((p).parts)[1]).kept FROM arr_wrapped_v48', 'SELECT 1', [[note]], [25])
            sql(f'SELECT (parts[1]).bad FROM {row_table} WHERE false', state='42703')
            binary(select, [(b'first', 0, 0, item_oid, -1, -1, 1), (b'note', 0, 0, 25, -1, -1, 1),
                            (b'other', 0, 0, 23, 4, -1, 1)],
                   [[binary_record((23, int4(7)), (25, note.encode())), note.encode(), int4(96)],
                    [None, None, None], [None, None, None]])

        check_values()
        check_catalog()
        sql('BEGIN', 'BEGIN', tx=b'T')
        sql(f'UPDATE {row_table} SET parts=ARRAY[ROW(9,\'different\')::{type_name}] WHERE k=1', 'UPDATE 1', tx=b'T')
        sql(f'SELECT (parts[1]).i FROM {row_table} WHERE k=1', 'SELECT 1', [['9']], tx=b'T')
        sql('ROLLBACK', 'ROLLBACK')
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
        sql(identities, 'SELECT 1', [[str(n) for n in (item_oid, alt_oid, array_oid, alt_array_oid)]])
        check_values()
        check_catalog()
        print('Stored record array subscripts, binary fields and restart verified.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                client.simple_query(sock, 'ROLLBACK')
                for kind, name in reversed(made):
                    sql(f'DROP {kind} {name}', f'DROP {kind}')
            finally:
                sock.close()


if __name__ == '__main__':
    main()
