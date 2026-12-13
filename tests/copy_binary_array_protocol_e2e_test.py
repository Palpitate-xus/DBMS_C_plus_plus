#!/usr/bin/env python3
"""Binary COPY array contents and shape. --reference18 needs a local PG server."""
from pathlib import Path
import struct
import tempfile
import uuid

from array_binary_result_protocol_e2e_test import binary_array, examples, numeric
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def main():
    review = Review('COPY_BINARY_ARRAY')
    client = review.client
    table = 'copy_arrays_' + uuid.uuid4().hex
    checks = 0

    def command(sql, *, state=None, tag=None, rows=None, ready=b'I'):
        nonlocal checks
        reply = client.simple_query(review.sock, sql)
        result = review.runner.decode_wire_result(reply)
        assert result[1] == state and reply[-1] == (b'Z', ready), (sql, result[:3])
        if tag is not None:
            assert result[4] == tag, (sql, result[4])
        if rows is not None:
            assert result[0] == rows, (sql, result[0], rows)
        checks += 1

    def begin(sql, kind, width, extended):
        sock = review.sock
        if extended:
            sock.sendall(client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                         client.typed(b'B', bytes(8)) + client.typed(b'E', bytes(5)) +
                         (client.typed(b'S', b'') if kind == b'H' else b''))
            assert client.read_message(sock) == (b'1', b'')
            assert client.read_message(sock) == (b'2', b'')
        else:
            sock.sendall(client.typed(b'Q', sql.encode() + b'\0'))
        response = client.read_message(sock)
        assert response == (kind, b'\1' + struct.pack('!h', width) + b'\0\1' * width), (sql, response)

    def load(records, *, extended=False, columns='', state=None, ready=b'I'):
        nonlocal checks
        sql = f'COPY {table}{columns} FROM STDIN (FORMAT binary)'
        begin(sql, b'G', 3, extended)
        data = HEADER + b''.join(records) + TRAILER
        # Split array dimensions, element lengths, signed values and UTF-8.
        messages = b''.join(client.typed(b'd', bytes([ch])) for ch in data)
        review.sock.sendall(messages + client.typed(b'c', b'') +
                            (client.typed(b'S', b'') if extended else b''))
        reply = client.read_until_ready(review.sock)
        if state:
            assert [k for k, _ in reply] == [b'E', b'Z'], (data[-80:], reply)
            assert review.runner.decode_wire_result(reply)[1] == state, (state, data[-80:], reply)
            assert reply[-1] == (b'Z', ready)
        else:
            assert reply == [(b'C', f'COPY {len(records)}\0'.encode()), (b'Z', ready)], reply
        checks += 1

    def export(target, records, *, extended=False, width=3):
        nonlocal checks
        sql = f'COPY {target} TO STDOUT (FORMAT binary)'
        begin(sql, b'H', width, extended)
        reply = client.read_until_ready(review.sock)
        assert [k for k, _ in reply] == [b'd'] * (len(records) + 1) + [b'c', b'C', b'Z'], sql
        assert reply[-3:] == [(b'c', b''), (b'C', f'COPY {len(records)}\0'.encode()), (b'Z', b'I')]
        for i, expected in enumerate([*records, TRAILER]):
            if i == 0:
                expected = HEADER + expected
            actual = reply[i][1]
            assert actual == expected, (sql, i, actual[:200], expected[:200])
        checks += 1

    empty_int = binary_array(23, [])
    empty_text = binary_array(25, [])
    grid = binary_array(23, [integer(-2**31), None, integer(0), integer(2**31 - 1)],
                        [(2, -3), (2, 0)])
    words = binary_array(25, [None, b'NULL', b'', b'null', b'\\', b'"', b'a,b', b'{x}',
                              b' a ', '京\n\t'.encode()], [(2, 0), (5, -1)])
    six = binary_array(23, [integer(7)], [(1, 1)] * 6)
    values = [(integer(1), grid, words), (integer(2), empty_int, None),
              (integer(3), None, empty_text), (integer(4), six, binary_array(25, [None]))]
    records = [row(*v) for v in values]
    ordered = f'(SELECT id, nums, labels FROM {table} ORDER BY id)'
    try:
        command(f'CREATE TABLE {table}(id int PRIMARY KEY, nums integer[], labels text[])')
        # Plain SQL and COPY share the storage formatter. Quoted whitespace
        # must survive both paths, even when it is the only element.
        command(f"""INSERT INTO {table} VALUES
                    (1, '{{+01,-0,2}}', '{{"\tlabel\t","x\n"," a","a,b","NULL",NULL}}')""")
        command(f'SELECT nums, labels[1], labels[2] FROM {table}',
                rows=[['{1,0,2}', '\tlabel\t', 'x\n']])
        command(f"""UPDATE {table} SET labels='{{"\t"}}' WHERE id=1""")
        export(table, [row(integer(1), binary_array(23, [integer(1), integer(0), integer(2)]),
                           binary_array(25, [b'\t']))])
        command(f'TRUNCATE {table}')
        # Exercise inline and external integer values on both sides of 1 KiB.
        numbers = list(range(1024))
        literal = '{' + ','.join(map(str, numbers)) + '}'
        command(f"INSERT INTO {table} VALUES (1, '{literal}', NULL)")
        command(f"UPDATE {table} SET nums='[0:1023]={literal}' WHERE id=1")
        command(f'SELECT nums[0], nums[1023] FROM {table}', rows=[['0', '1023']])
        export(ordered, [row(integer(1), binary_array(23, list(map(integer, numbers)), [(1024, 0)]), None)])
        command(f'TRUNCATE {table}')
        for extended in (False, True):
            load([row(c, a, b) for a, b, c in values], extended=extended, columns='(labels,id,nums)')
            export(table, records, extended=extended)
            export(f'{table}(labels,nums)', [row(c, b) for _, b, c in values],
                   width=2, extended=extended)
            export(ordered, records, extended=extended)
            command(f'TRUNCATE {table}')

            # PostgreSQL derives the output flags from the actual elements.
            # A non-builtin wire OID does not override the target element type.
            unflagged = binary_array(23, [None])
            unflagged = unflagged[:4] + integer(0) + unflagged[8:]
            load([row(integer(1), unflagged, binary_array(25, [], [(0, 5)])),
                  row(integer(2), binary_array(16384, [integer(9)]), None)], extended=extended)
            export(table, [row(integer(1), binary_array(23, [None]), empty_text),
                           row(integer(2), binary_array(23, [integer(9)]), None)], extended=extended)
            command(f'TRUNCATE {table}')

            one = binary_array(23, [], [(1, 1)])
            for malformed, state in [
                    (b'', '08P01'), (integer(-1), '22P03'), (integer(7), '54000'),
                    (integer(1) + integer(2), '22P03'), (empty_text, '42804'),
                    (one[:19], '08P01'), (binary_array(23, [], [(-1, 1)]), '54000'),
                    (binary_array(23, [], [(1, 2**31 - 1)]), '54000'),
                    (binary_array(23, [], [(50000, 1), (50000, 1)]), '54000'),
                    (one, '08P01'), (one + integer(-2), '22P03'),
                    (one + integer(4) + b'x', '22P03'),
                    (binary_array(23, [bytes(3)]), '08P01'),
                    (binary_array(23, [bytes(5)]), '22P03'),
                    (empty_int + b'x', '22P03'), (grid + b'x', '22P03')]:
                load([records[0], row(integer(2), malformed, None)], extended=extended, state=state)
                command(f'SELECT id FROM {table}', rows=[])
            for invalid in (b'\xff', b'a\0b'):
                load([records[0], row(integer(2), None, binary_array(25, [invalid]))],
                     extended=extended, state='22021')
                export(table, [], extended=extended)

        command('BEGIN', ready=b'T')
        load([records[0]], ready=b'T')
        command('SAVEPOINT before_bad', ready=b'T')
        load([records[1], row(integer(3), empty_text, None)], extended=True, state='42804', ready=b'E')
        command('ROLLBACK TO SAVEPOINT before_bad', ready=b'T')
        command('COMMIT')
        export(table, [records[0]])
        command(f'TRUNCATE {table}')

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'arrays.bin'
            src = f"COPY {table} FROM '{path}' (FORMAT binary)"
            dst = f"COPY {table} TO '{path}' (FORMAT binary)"
            # Match every admitted array codec against PostgreSQL's own
            # receiver and sender, including the two timestamp infinities.
            types = {
                16: 'boolean', 17: 'bytea', 20: 'bigint', 21: 'smallint',
                23: 'integer', 25: 'text', 700: 'real', 701: 'double precision',
                1082: 'date', 1083: 'time', 1114: 'timestamp', 1184: 'timestamptz',
                1186: 'interval', 1266: 'timetz', 1700: 'numeric', 2950: 'uuid',
                3220: 'pg_lsn', 3802: 'jsonb',
            }
            samples = {oid: data for _, oid, _, data in examples() if oid in types}
            samples.update({
                1186: [struct.pack('!qii', 1234567, 5, 2), None, struct.pack('!qii', -1234567, -5, -2)],
                1266: [struct.pack('!qi', 123456789, 3600), None],
                3220: [bytes(8), None, b'\xff' * 8],
                3802: [b'\x01{"x": true}', None, b'\x01null', b'\x01[1, 2]'],
            })
            definitions = [f'a{oid} {typ}[]' for oid, typ in types.items()]
            fields = [binary_array(oid, samples[oid], [(1, -2), (len(samples[oid]), 2)])
                      for oid in types]
            rounded = fields.copy()
            for oid, padding in [(1083, 0), (1266, 4), (1114, 0), (1184, 0), (1186, 8), (1700, 0)]:
                modifier = '(6,2)' if oid == 1700 else '(0)'
                definitions.append(f'm{oid} {types[oid]}{modifier}[]')
                before = numeric('1.786') if oid == 1700 else struct.pack('!q', 600000) + bytes(padding)
                after = numeric('1.79') if oid == 1700 else struct.pack('!q', 1000000) + bytes(padding)
                fields.append(binary_array(oid, [before, None]))
                rounded.append(binary_array(oid, [after, None]))
            command(f"CREATE TABLE {table}_types ({', '.join(definitions)})")
            path.write_bytes(HEADER + row(*fields) + TRAILER)
            command(f"COPY {table}_types FROM '{path}' (FORMAT binary)", tag='COPY 1')
            export(table + '_types', [row(*rounded)], width=len(fields))
            export(f'(SELECT * FROM {table}_types)', [row(*rounded)], extended=True, width=len(fields))
            command(f'DROP TABLE {table}_types')

            if review.server:
                # The text expansion of a small numeric exceeds this engine's
                # 16 MiB decoded array limit. Roll back the preceding good row.
                command(f'CREATE TABLE {table}_budget (a numeric[], b numeric[])')
                small = binary_array(1700, [numeric('1')])
                zeros = binary_array(1700, [struct.pack('!hhhh', 0, 0, 0, 1000)] * 8500)
                path.write_bytes(HEADER + row(small, small) + row(zeros, zeros) + TRAILER)
                command(f"COPY {table}_budget FROM '{path}' (FORMAT binary)", state='54000')
                command(f'SELECT * FROM {table}_budget', rows=[])
                command(f'DROP TABLE {table}_budget')

            # Place the leading UTF-8 byte at the end of a 64 KiB file block.
            prefix = HEADER + row(integer(1), empty_int, binary_array(25, [b'']))
            large = b'x' * (65535 - len(prefix)) + '北'.encode() + b'y' * 4096
            big_row = row(integer(1), empty_int, binary_array(25, [large]))
            path.write_bytes(HEADER + big_row + TRAILER)
            command(src, tag='COPY 1')
            command(dst, tag='COPY 1')
            assert path.read_bytes() == HEADER + big_row + TRAILER
            path.write_bytes(HEADER + records[1] + row(integer(3), grid[:-1], None) + TRAILER)
            command(src, state='22P03')
            export(table, [big_row])
            command('BEGIN', ready=b'T')
            command(f"UPDATE {table} SET labels='{{short}}'", ready=b'T')
            command('ROLLBACK')
            export(ordered, [big_row])
            if review.server:
                command('BEGIN', ready=b'T')
                load([records[1]], extended=True, ready=b'T')
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server['sock']
            export(ordered, [big_row])
            command(dst, tag='COPY 1')
            assert path.read_bytes() == HEADER + big_row + TRAILER
        print('COPY_BINARY_ARRAY passed', checks, 'checks')
    finally:
        if not review.server:
            client.simple_query(review.sock, 'ROLLBACK')
            client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}, {table}_types')
        review.close()


if __name__ == '__main__':
    main()
