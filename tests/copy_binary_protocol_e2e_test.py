#!/usr/bin/env python3
"""PGCOPY wire and file bytes. --reference18 requires a local PostgreSQL instance."""
from pathlib import Path
import struct
import tempfile
import uuid

from compat.numeric_type_review import Review

HEADER = b'PGCOPY\n\xff\r\n\0' + bytes(8)
TRAILER = b'\xff\xff'


def row(*values):
    return struct.pack('!h', len(values)) + b''.join(
        struct.pack('!i', -1) if v is None else struct.pack('!i', len(v)) + v for v in values)


def integer(n):
    return struct.pack('!i', n)


def main():
    review = Review('COPY_BINARY')
    client = review.client
    name = 'cb_' + uuid.uuid4().hex
    types = name + '_types'
    check_count = 0

    def command(sql, *, state=None, rows=None, tag=None, ready=b'I'):
        nonlocal check_count
        messages = client.simple_query(review.sock, sql)
        result = review.runner.decode_wire_result(messages)
        assert result[1] == state and messages[-1] == (b'Z', ready), (sql, result[:3])
        if rows is not None:
            assert result[0] == rows, (sql, result[0], rows)
        if tag:
            assert result[4] == tag, (sql, result[4])
        check_count += 1

    def begin(sql, width, incoming, extended):
        sock = review.sock
        if extended:
            sock.sendall(client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                         client.typed(b'B', bytes(8)) + client.typed(b'E', bytes(5)) +
                         (b'' if incoming else client.typed(b'S', b'')))
            assert client.read_message(sock) == (b'1', b'')
            assert client.read_message(sock) == (b'2', b'')
        else:
            sock.sendall(client.typed(b'Q', sql.encode() + b'\0'))
        response = client.read_message(sock)
        assert response == (b'G' if incoming else b'H', b'\1' + struct.pack('!h', width)
                            + b'\0\1' * width), (sql, response)

    def load(target, width, raw, count=None, *, state=None, extended=False,
             ready=b'I', chunk=1, cancel=False):
        nonlocal check_count
        sql = f'COPY {target} FROM STDIN WITH (FORMAT binary)'
        begin(sql, width, True, extended)
        packets = [client.typed(b'd', raw[i:i+chunk]) for i in range(0, len(raw), chunk)]
        packets.append(client.typed(b'f', b'cancel\0') if cancel else client.typed(b'c', b''))
        if extended:
            packets.append(client.typed(b'S', b''))
        review.sock.sendall(b''.join(packets))
        reply = client.read_until_ready(review.sock)
        if state:
            assert [k for k, _ in reply] == [b'E', b'Z'], (sql, reply)
            assert review.runner.decode_wire_result(reply)[1] == state, (sql, raw[:65], reply)
            assert reply[-1] == (b'Z', ready)
        else:
            assert reply == [(b'C', f'COPY {count}\0'.encode()), (b'Z', ready)], (sql, reply)
        check_count += 1

    def export(target, width, records, extended=False):
        nonlocal check_count
        sql = f'COPY {target} TO STDOUT (FORMAT binary)'
        begin(sql, width, False, extended)
        reply = client.read_until_ready(review.sock)
        payloads = [*records, TRAILER]
        payloads[0] = HEADER + payloads[0]
        expected = [(b'd', r) for r in payloads] + [
            (b'c', b''), (b'C', f'COPY {len(records)}\0'.encode()), (b'Z', b'I')]
        assert len(reply) == len(expected), (sql, [k for k, _ in reply])
        for actual, want in zip(reply, expected):
            assert actual == want, (sql, actual[0], actual[1][:200], want[0], want[1][:200])
        check_count += 1

    try:
        command(f'CREATE TABLE {name}(id int PRIMARY KEY, label text, enabled boolean DEFAULT true)')
        export(name, 3, [])
        r1 = row(integer(-2147483648), '京\t\n'.encode(), b'\1')
        r2 = row(integer(2), None, b'\0')
        r3 = row(integer(3), b'', None)
        for extended in (False, True):
            load(name, 3, HEADER + r1 + r2 + r3 + TRAILER, 3, extended=extended)
            export(name, 3, [r1, r2, r3], extended)
            export(f'{name}(label,id)', 2, [row('京\t\n'.encode(), integer(-2147483648)),
                                           row(None, integer(2)), row(b'', integer(3))], extended)
            export(f'(SELECT id,label FROM {name} ORDER BY id DESC)', 2,
                   [row(integer(3), b''), row(integer(2), None),
                    row(integer(-2147483648), '京\t\n'.encode())], extended)
            command(f'TRUNCATE {name}')
            # Noncritical flags and arbitrary header extensions must be skipped.
            ext = HEADER[:11] + integer(1) + integer(3) + b'\0ab'
            load(name + '(label,id)', 2, ext + row(b'ok', integer(7)), 1, extended=extended)
            export(name, 3, [row(integer(7), b'ok', b'\1')], extended)
            command(f'TRUNCATE {name}')
            for raw, state in [
                (b'', '22P04'), (b'X' + HEADER[1:], '22P04'), (HEADER[:-1], '22P04'),
                (HEADER[:11] + integer(65536) + bytes(4), '22P04'),
                (HEADER[:11] + integer(131072) + bytes(4), '22P04'),
                (HEADER[:15] + integer(-1), '22P04'), (ext[:-1], '22P04'),
                (HEADER + r1 + TRAILER + b'x', '22P04'), (HEADER + r1 + r2[:-1], '22P04'),
                (HEADER + r1 + b'\0\3\0', '22P04'), (HEADER + r1 + b'\0\3' + integer(-2), '22P04'),
                (HEADER + r1 + row(integer(4)), '22P04'),
                (HEADER + r1 + row(b'bad', None, None), '08P01'),
                (HEADER + r1 + row(bytes(5), None, None), '22P03'),
                (HEADER + r1 + row(integer(4), b'\0', None), '22021'),
                (HEADER + r1 + row(integer(4), b'\xff', None), '22021'),
                (HEADER + r1 + r1 + TRAILER, '23505')]:
                load(name, 3, raw, state=state, extended=extended)
                command(f'SELECT * FROM {name}', rows=[])
            load(name, 3, HEADER + r1 + TRAILER, state='57014', cancel=True, extended=extended)
            export(name, 3, [])
        for options, state in [("NULL 'X'", '42601'), ("DELIMITER '|'", '42601'),
                               ("DEFAULT 'D'", '42601'), ('HEADER', '0A000'),
                               ('ON_ERROR ignore', '42601')]:
            command(f"COPY {name} FROM STDIN (FORMAT binary, {options})", state=state)
        command('BEGIN', ready=b'T')
        command(f'INSERT INTO {name} VALUES(4,\'keep\',true)', ready=b'T')
        command('SAVEPOINT before_load', ready=b'T')
        load(name, 3, HEADER + r1 + r1 + TRAILER, state='23505', extended=True, ready=b'E')
        command('ROLLBACK TO SAVEPOINT before_load', ready=b'T')
        command('COMMIT')
        export(name, 3, [row(integer(4), b'keep', b'\1')])
        command(f'TRUNCATE {name}')

        command(f'''CREATE TABLE {types}(a smallint,b bigint,c bytea,d numeric(8,2),e uuid,
                    f date,g time,h timestamp,i timestamptz,j timetz,k real,l double precision,
                    m varchar(8),n interval,o char(4),p oid,q pg_lsn,r jsonb)''')
        values = [struct.pack('!h', -32768), struct.pack('!q', -2**63), b'\0\xff\\hi',
                  struct.pack('!6h', 2, 0, 0x4000, 2, 12, 3400), bytes(range(16)),
                  integer(-1), struct.pack('!q', 86400000000), struct.pack('!q', -1),
                  struct.pack('!q', 1000001), struct.pack('!qi', 123456, -19800),
                  struct.pack('!f', 1.12345678), struct.pack('!d', -2.5000000000000004), b'text',
                  struct.pack('!qii', -123456, 2, 1), b'abc ', b'\xff' * 4,
                  bytes(range(8)), b'\1{"a": 1}']
        load(types, len(values), HEADER + row(*values) + TRAILER, 1)
        export(types, len(values), [row(*values)])
        load(types + '(c,h,g)', 3, HEADER + row(b'', struct.pack('!q', -2000001),
                                                struct.pack('!q', 1)) + TRAILER, 1)
        export(types + '(c,h,g)', 3, [row(values[2], values[7], values[6]),
                                      row(b'', struct.pack('!q', -2000001), struct.pack('!q', 1))])
        load(types + '(g)', 1, HEADER + row(struct.pack('!q', 86400000001)) + TRAILER,
             state='22008')
        load(types + '(j)', 1, HEADER + row(struct.pack('!qi', 0, 57600)) + TRAILER,
             state='22009')
        load(name, 3, HEADER + row(integer(9), b'', b'\x02') + TRAILER, 1)
        export(name, 3, [row(integer(9), b'', b'\x01')])
        command(f'TRUNCATE {name}')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'data.pgcopy'
            src = f"COPY {name} FROM '{path}' (FORMAT binary)"
            dst = f"COPY {name} TO '{path}' (FORMAT binary)"
            command(dst, tag='COPY 0')
            assert path.read_bytes() == HEADER + TRAILER
            long_row = row(integer(5), b'a' * 65535 + '北'.encode(), b'\x01')
            data = HEADER + r1 + long_row + TRAILER
            path.write_bytes(data)
            command(src, tag='COPY 2')
            command(dst, tag='COPY 2')
            assert path.read_bytes() == data
            path.write_bytes(HEADER + r2 + r3[:-1])
            command(src, state='22P04')
            export(name, 3, [r1, long_row])
            if review.server:
                command('BEGIN', ready=b'T')
                load(name, 3, HEADER + r2 + TRAILER, 1, ready=b'T')
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server['sock']
                export(name, 3, [r1, long_row])
                command(f'SELECT id FROM {name} WHERE id=5', rows=[['5']])
                command(f'CREATE TABLE {name}_unsupported (items integer[])')
                before = path.read_bytes()
                command(f"COPY {name}_unsupported TO '{path}' (FORMAT binary)", state='0A000')
                assert path.read_bytes() == before
                command(f'COPY {name}_unsupported FROM STDIN (FORMAT binary)', state='0A000')
        print('COPY_BINARY passed', check_count, 'checks')
    finally:
        if not review.server:
            client.simple_query(review.sock, 'ROLLBACK')
            client.simple_query(review.sock, f'DROP TABLE IF EXISTS {name}, {types}')
        review.close()


if __name__ == '__main__':
    main()
