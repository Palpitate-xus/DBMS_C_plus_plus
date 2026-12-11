#!/usr/bin/env python3
"""Evolve members of stored named-record arrays without losing the old field order."""
import csv
import io
import os
from pathlib import Path
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from array_binary_result_protocol_e2e_test import binary_array
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4, record_text


def array_body(*cells):
    def element(cell):
        if cell is None:
            return 'NULL'
        if isinstance(cell, tuple):
            return array_body(*cell)
        if any(ch in ',{}"\\' or ch.isspace() for ch in cell):
            return '"' + cell.replace('\\', '\\\\').replace('"', '\\"') + '"'
        return cell
    return '{' + ','.join(map(element, cells)) + '}'


def literal(text):
    return "'" + text.replace("'", "''") + "'"


def main():
    client = runner.load_protocol_client()
    server = None
    reference = '--reference18' in sys.argv
    upgrade = os.environ.get('DBMS_ARRAY_EVOLUTION_UPGRADE_FROM')
    destination = os.path.abspath(runner.DBMS_MAIN)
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
    binary_count = 0
    item, holder, rows = 'evolve_item_v51', 'evolve_holder_v51', 'evolve_rows_v51'
    plain = 'evolve_plain_v51'
    separate = 'evolve_other_v51'
    plain_rows = 'evolve_plain_rows_v51'
    note = '  café, "inner"\\  '
    # A long field containing record syntax is still plain text.
    long_note = 'x' * 980 + '(literal,record)'
    bounds = '[-1:0][3:4]='

    def sql(query, tag, data=None, oids=None, state=None, tx=b'I'):
        nonlocal count
        count += 1
        packets = client.simple_query(sock, query)
        actual, error, message, _, command, types = runner.decode_wire_result(packets, include_types=True)
        assert (command, error, packets[-1]) == (tag, state, (b'Z', tx)), (query, error, message, packets)
        if data is not None:
            assert actual == data, (query, actual, data)
        if oids is not None:
            assert types == oids, (query, types, oids)
        return actual

    def create(kind, name, definition=''):
        sql(f'CREATE {kind} {name} {definition}', f'CREATE {kind}')
        created.append((kind, name))

    def drop(kind, name):
        sql(f'DROP {kind} {name}', f'DROP {kind}')
        created.remove((kind, name))

    def crash():
        nonlocal sock
        runner.restart_ours_after_crash(server, client)
        sock = server['sock']

    def binary(query, expected, types):
        nonlocal binary_count
        send = client.typed
        sock.sendall(send(b'P', b'\0' + query.encode() + b'\0\0\0') +
                     send(b'B', b'\0\0' + struct.pack('!HHHH', 0, 0, 1, 1)) + send(b'D', b'P\0') +
                     send(b'E', b'\0\0\0\0\0') + send(b'S', b''))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b'1', b'2', b'T', b'D', b'C', b'Z'], packets
        assert [(col[3], col[-1]) for col in client.row_description_fields([packets[2]])] == [
            (oid, 1) for oid in types], packets
        assert packets[3:] == [(b'D', struct.pack('!H', len(expected)) +
                               b''.join(binary_field(field) for field in expected)),
                               (b'C', b'SELECT 1\0'), (b'Z', b'I')], packets
        binary_count += 1

    projection = f'SELECT k,parts,p,chain,stage FROM {rows} ORDER BY k'
    alt = record_text('88', 'unrelated')
    separate_array = array_body(alt)

    def table_values(version, include_new=False, changed_marker=False):
        def shape(number, kept, flag, replacement=None):
            if version == 1:
                return record_text(number, kept, flag)
            fields = (kept, flag, replacement)
            return record_text(*fields, None) if version == 3 else record_text(*fields)

        left = shape('21', note, 't')
        other = shape('32', '', 'f')
        in_holder = shape('46', 'deep', 'f')
        adjacent = shape('47', 'sibling', 't')
        long = shape('9', long_note, None)
        result = [
            ['1', bounds + array_body((left, None), (other, left)),
             record_text(array_body(left), adjacent, separate_array),
             array_body(record_text(array_body(in_holder), None, None)), 'changed' if changed_marker else 'old'],
            ['2', '{}', record_text('{}', None, '{}'), '{}', None],
            ['3', None, None, None, 'nulls'],
            ['4', array_body(long), None, None, 'long'],
        ]
        if include_new:
            result.append(['5', array_body(shape(None, 'new', 'f', '51')), None, None, 'new'])
        return result

    try:
        create('SCHEMA', separate)
        create('TYPE', f'{separate}.{item}', 'AS (n integer, kept text)')
        create('TYPE', item, 'AS (n integer, kept text)')
        create('TYPE', plain, f'AS (item {item})')
        create('TABLE', plain_rows, f'(p {plain})')
        sql(f"INSERT INTO {plain_rows} VALUES (ROW(ROW(7,'plain')::{item})::{plain})", 'INSERT 0 1')
        sql(f'ALTER TYPE {item} ADD ATTRIBUTE flag boolean', 'ALTER TYPE')
        # The ordinary nested data above uses the first declaration. Arrays
        # are introduced later, so their untagged data uses the second one.
        create('TYPE', holder, f'AS (parts {item}[], adjacent {item}, alt {separate}.{item}[])')
        create('TABLE', rows, f'(k int PRIMARY KEY, parts {item}[], p {holder}, chain {holder}[], stage text)')
        direct = table_values(1)[0][1]
        alt_type = f'{separate}.{item}'
        note_sql = "'  café, \"inner\"' || chr(92) || '  '"
        nested = (f"ROW(ARRAY[ROW(21,{note_sql},true)::{item}],ROW(47,'sibling',true)::{item},"
                  f"ARRAY[ROW(88,'unrelated')::{alt_type}])::{holder}")
        chain = (f"ARRAY[ROW(ARRAY[ROW(46,'deep',false)::{item}],NULL::{item},"
                 f"NULL::{alt_type}[])::{holder}]")
        empty = f"ROW('{{}}'::{item}[],NULL::{item},'{{}}'::{alt_type}[])::{holder}"
        sql(f"INSERT INTO {rows} VALUES (1,{literal(direct)},{nested},{chain},'old'),"
            f"(2,'{{}}',{empty},'{{}}',NULL),(3,NULL,NULL,NULL,'nulls'),"
            f"(4,{literal(table_values(1)[3][1])},NULL,NULL,'long')", 'INSERT 0 4')
        column_query = (f"SELECT atttypid,attndims FROM pg_attribute WHERE attrelid='{rows}'::regclass "
                        "AND attname IN ('parts','chain') ORDER BY attnum")
        stored_types = sql(column_query, 'SELECT 2')
        if upgrade:
            server['process'].args[0] = destination
            crash()

        oid_query = (f"SELECT '{item}'::regtype::oid,'{item}[]'::regtype::oid,"
                     f"'{holder}'::regtype::oid,'{holder}[]'::regtype::oid")
        ids = sql(oid_query, 'SELECT 1')
        item_oid, array_oid, holder_oid, chain_oid = map(int, ids[0])
        oids = [23, array_oid, holder_oid, chain_oid, 25]
        assert len(set(ids[0])) == 4
        current_types = [[str(array_oid), '1'], [str(chain_oid), '1']]
        old_types = [[str(item_oid), '1'], [str(holder_oid), '1']]
        assert stored_types == current_types or (upgrade and stored_types == old_types), stored_types
        sql(projection, 'SELECT 4', table_values(1), oids)
        initial_left = binary_record((23, int4(21)), (25, note.encode()), (16, b'\x01'))
        initial_other = binary_record((23, int4(32)), (25, b''), (16, b'\0'))
        binary(f'SELECT parts FROM {rows} WHERE k=1',
               [binary_array(item_oid, [initial_left, None, initial_other, initial_left], [(2, -1), (2, 3)])],
               [array_oid])
        sql(f'SELECT (p).item FROM {plain_rows}', 'SELECT 1', [[record_text('7', 'plain', None)]], [item_oid])
        if server:
            heap = Path(server['dir']) / 'info' / f'{rows}.dt'
            original = heap.read_bytes()
            assert original, heap

        replace = f'ALTER TYPE {item} DROP ATTRIBUTE n, ADD ATTRIBUTE n integer'
        sql('BEGIN', 'BEGIN', tx=b'T')
        sql('SAVEPOINT old_layout', 'SAVEPOINT', tx=b'T')
        sql(replace, 'ALTER TYPE', tx=b'T')
        sql(projection, 'SELECT 4', table_values(2), oids, tx=b'T')
        sql('ROLLBACK TO old_layout', 'ROLLBACK', tx=b'T')
        sql(projection, 'SELECT 4', table_values(1), oids, tx=b'T')
        sql(replace, 'ALTER TYPE', tx=b'T')
        sql('COMMIT', 'COMMIT')
        if server:
            assert heap.read_bytes() == original, 'type DDL rewrote the table'
        sql(f"INSERT INTO {rows}(k,parts,stage) VALUES (5,ARRAY[ROW('new',false,51)::{item}],'new')",
            'INSERT 0 1')
        sql(f"UPDATE {rows} SET stage='changed' WHERE k=1", 'UPDATE 1')
        sql(f'ALTER TYPE {item} ADD ATTRIBUTE score bigint', 'ALTER TYPE')
        final = table_values(3, True, True)
        sql(f'UPDATE {rows} SET parts={literal(final[3][1])} WHERE k=4', 'UPDATE 1')
        sql(projection, 'SELECT 5', final, oids)
        sql(f'SELECT (p).item FROM {plain_rows}', 'SELECT 1',
            [[record_text('plain', None, None, None)]], [item_oid])
        sql(f'SELECT (parts[-1][3]).kept, (parts[-1][4]).kept, (parts[0][3]).kept,'
            f' (((p).parts)[1]).flag, (((p).alt)[1]).n FROM {rows} WHERE k=1',
            'SELECT 1', [[note, None, '', 't', '88']], [25, 25, 25, 16, 23])
        sql(f'SELECT (q.parts[k-2][k+2]).kept,(q.parts[k-2][NULL]).n,'
            f' (q.parts[k-2][k+9]).n FROM {rows} AS q WHERE k=1',
            'SELECT 1', [[note, None, None]], [25, 23, 23])
        sql(f'SELECT k,(parts[1]).kept,(parts[1]).score FROM {rows} WHERE k>=3 ORDER BY k',
            'SELECT 3', [['3', None, None], ['4', long_note, None], ['5', 'new', None]], [23, 25, 20])
        sql(f"SELECT k,CASE WHEN k=5 THEN (parts[k-4]).kept ELSE stage END "
            f"FROM {rows} WHERE k>=3 ORDER BY k",
            'SELECT 3', [['3','nulls'], ['4','long'], ['5','new']], [23,25])

        binary(f'SELECT parts[1],(parts[1]).n FROM {rows} WHERE k=5',
               [binary_record((25,b'new'), (16,b'\0'), (23,int4(51)), (20,None)), int4(51)], [item_oid,23])
        alt_oid, alt_array_oid = map(int, sql(
            f"SELECT '{alt_type}'::regtype::oid,'{alt_type}[]'::regtype::oid", 'SELECT 1')[0])

        def revised(kept, flag, n=None):
            return binary_record((25, kept), (16, flag), (23, n), (20, None))

        changed = revised(note.encode(), b'\x01')
        second = revised(b'', b'\0')
        adjacent = revised(b'sibling', b'\x01')
        deep = revised(b'deep', b'\0')
        other_type_record = binary_record((23, int4(88)), (25, b'unrelated'))
        parts_bytes = binary_array(item_oid, [changed, None, second, changed], [(2, -1), (2, 3)])
        holder_bytes = binary_record((array_oid, binary_array(item_oid, [changed])),
                                     (item_oid, adjacent), (alt_array_oid, binary_array(alt_oid, [other_type_record])))
        chain_value = binary_record((array_oid, binary_array(item_oid, [deep])),
                                    (item_oid, None), (alt_array_oid, None))
        chain_bytes = binary_array(holder_oid, [chain_value])

        def full_array_row():
            binary(f'SELECT parts,p,chain FROM {rows} WHERE k=1',
                   [parts_bytes, holder_bytes, chain_bytes], [array_oid, holder_oid, chain_oid])

        full_array_row()
        binary(f'SELECT parts,p,chain FROM {rows} WHERE k=2',
               [binary_array(item_oid, []), binary_record((array_oid, binary_array(item_oid, [])),
                (item_oid, None), (alt_array_oid, binary_array(alt_oid, []))), binary_array(holder_oid, [])],
               [array_oid, holder_oid, chain_oid])
        binary(f'SELECT parts,p,chain FROM {rows} WHERE k=3', [None, None, None],
               [array_oid, holder_oid, chain_oid])
        binary(f'SELECT parts FROM {rows} WHERE k=4',
               [binary_array(item_oid, [revised(long_note.encode(), None)])], [array_oid])
        binary(f'SELECT parts FROM {rows} WHERE k=5',
               [binary_array(item_oid, [revised(b'new', b'\0', int4(51))])], [array_oid])
        exported = client.simple_query(sock, f'COPY ({projection}) TO STDOUT WITH (FORMAT csv)')
        assert exported[0][0] == b'H' and exported[-2:] == [(b'C', b'COPY 5\0'), (b'Z', b'I')], exported
        data = b''.join(value for kind, value in exported if kind == b'd').decode()
        assert list(csv.reader(io.StringIO(data))) == [[cell or '' for cell in row] for row in final]

        if server:
            # Distinct anchors 0 and 1 must survive reloading the actual
            # sidecar rather than only the in-memory table schema.
            sidecar = Path(server['dir']) / 'info' / '.types'
            owned = [line.split('|') for line in sidecar.read_text().splitlines()
                     if line.startswith(f'DBMS_COMPOSITE_V6:{item.encode().hex()}|')]
            assert len(owned) == 1 and owned[0][5:7] == ['0', '1'], owned
            crash()
            sql(projection, 'SELECT 5', final, oids)
            full_array_row()
            sql('BEGIN', 'BEGIN', tx=b'T')
            sql(f'ALTER TYPE {item} DROP ATTRIBUTE kept', 'ALTER TYPE', tx=b'T')
            sql(f"UPDATE {rows} SET parts=ARRAY[ROW(true,99,2::bigint)::{item}] WHERE k=5",
                'UPDATE 1', tx=b'T')
            sql(f'SELECT (parts[1]).n FROM {rows} WHERE k=5', 'SELECT 1', [['99']], tx=b'T')
            crash()
            sql(projection, 'SELECT 5', final, oids)
            full_array_row()

            create('INDEX', 'evolve_parts_v51', f'ON {rows}(parts)')
            sql(f'ALTER TYPE {item} ADD ATTRIBUTE indexed int', None, state='0A000')
            sql(projection, 'SELECT 5', final, oids)
            drop('INDEX', 'evolve_parts_v51')
        sql(oid_query, 'SELECT 1', ids)
        sql(column_query, 'SELECT 2', stored_types)

        create('TYPE', 'evolve_empty_v51', 'AS (n int)')
        create('TABLE', 'evolve_empty_rows_v51', '(k int PRIMARY KEY,p evolve_empty_v51[])')
        sql("INSERT INTO evolve_empty_rows_v51 VALUES (1,'{(7),NULL}'),(2,'{}')", 'INSERT 0 2')
        sql('ALTER TYPE evolve_empty_v51 DROP ATTRIBUTE n', 'ALTER TYPE')
        empty_rows = 'SELECT k,p FROM evolve_empty_rows_v51 ORDER BY k'
        sql(empty_rows, 'SELECT 2', [['1','{(),NULL}'],['2','{}']])
        sql("INSERT INTO evolve_empty_rows_v51 VALUES (3,'{(),NULL}')", 'INSERT 0 1')
        sql('ALTER TYPE evolve_empty_v51 ADD ATTRIBUTE n int', 'ALTER TYPE')
        sql('SELECT k,(p[1]).n FROM evolve_empty_rows_v51 ORDER BY k',
            'SELECT 3', [['1',None],['2',None],['3',None]])
        if server:
            empty_layout = [line.split('|') for line in sidecar.read_text().splitlines()
                            if line.startswith(f'DBMS_COMPOSITE_V6:{"evolve_empty_v51".encode().hex()}|')]
            assert len(empty_layout) == 1 and empty_layout[0][5:7] == ['~', '0'], empty_layout
            crash()
            sql(empty_rows, 'SELECT 3', [['1','{(),NULL}'],['2','{}'],['3','{(),NULL}']])
        registration = 'legacy element OIDs' if stored_types == old_types else 'array OIDs'
        print(f'{count} SQL and {binary_count} binary checks plus COPY passed ({registration}).')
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
