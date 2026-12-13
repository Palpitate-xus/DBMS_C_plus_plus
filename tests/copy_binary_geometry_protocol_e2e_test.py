#!/usr/bin/env python3
"""Binary geometry COPY. --reference18 requires a local PostgreSQL 18.6 server."""
from pathlib import Path
import struct
import tempfile
import uuid

from array_binary_result_protocol_e2e_test import binary_array
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def doubles(*coordinates):
    return struct.pack('!' + 'd' * len(coordinates), *coordinates)


def main():
    review = Review('COPY_BINARY_GEOMETRY')
    table = 'geo_' + uuid.uuid4().hex
    wire = BinaryCopy(review, table)
    command, load, export = wire.command, wire.load, wire.export
    ordered = f'(SELECT * FROM {table} ORDER BY id)'
    points = integer(2) + doubles(1, -2, 3.25, 4)
    cases = [
        ('point', 600, doubles(1.25, -0.0), doubles(-1.2345678901234567, 5e-324)),
        ('lseg', 601, doubles(1, 4, 2, 3), doubles(-4, -3, -2, -1)),
        ('path', 602, b'\0' + points, b'\1' + points),
        ('box', 603, doubles(2, 4, 1, 3), doubles(-0.0, 0.0, 0.0, -0.0)),
        ('polygon', 604, points, integer(1) + doubles(5, 6)),
        ('line', 628, doubles(1, -1, 0), doubles(1.0001e-6, 0, 2)),
        ('circle', 718, doubles(-2, 3, 0), doubles(-1.5, 0.5, 1e12)),
    ]
    try:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'shape.bin'
            for typ, oid, a, b in cases:
                command(f'CREATE TABLE {table}(id int PRIMARY KEY, v {typ}, items {typ}[])')
                grid = binary_array(oid, [a, None, b, a], [(2, -3), (2, 0)])
                records = [row(integer(1), a, grid), row(integer(2), b, binary_array(oid, [])),
                           row(integer(3), None, None)]
                for extended in (False, True):
                    load(records, extended=extended)
                    export(table, records, extended=extended)
                    export(ordered, records, extended=extended)
                    reversed_cols = [row(grid, a), row(binary_array(oid, []), b), row(None, None)]
                    export(f'{table} (items,v)', reversed_cols, width=2, extended=extended)
                    command(f'TRUNCATE {table}')
                raw = HEADER + b''.join(records) + TRAILER
                path.write_bytes(raw)
                command(f"COPY {table} FROM '{path}' (FORMAT binary)", tag='COPY 3')
                path.unlink()
                command(f"COPY {ordered} TO '{path}' (FORMAT binary)", tag='COPY 3')
                assert path.read_bytes() == raw, typ
                command(f'TRUNCATE {table}')
                invalid = [(a[:-1], '08P01'), (a + b'x', '22P03')]
                if typ in ('polygon', 'path'):
                    flag = b'\1' if typ == 'path' else b''
                    invalid.extend((flag + integer(n), '22P03') for n in (0, -1, 2147483647))
                    invalid.append((flag + integer(1000), '08P01'))
                if typ == 'line':
                    invalid.extend((doubles(x, -x, 1), '22P03') for x in (0, 1e-6))
                if typ == 'circle':
                    invalid.append((doubles(0, 1, -0.25), '22P03'))
                if typ == 'point' and review.server:
                    invalid.extend((doubles(x, 0), '22P03') for x in (float('nan'), float('inf')))
                for bad, state in invalid:
                    load([records[0], row(integer(4), bad, None)], state=state)
                    load([records[0], row(integer(5), None, binary_array(oid, [bad]))],
                         extended=True, state=state)
                    export(table, [])
                if typ in ('path', 'box'):
                    incoming = b'\xff' + points if typ == 'path' else doubles(1, 4, 2, 3)
                    canonical = b if typ == 'path' else a
                    load([row(integer(1), incoming, None)])
                    export(table, [row(integer(1), canonical, None)])
                    command(f'TRUNCATE {table}')
                command(f'DROP TABLE {table}')

            command(f'CREATE TABLE {table}(id int PRIMARY KEY, v polygon, items polygon[])')
            polygon = integer(4097) + doubles(3, -2) * 4097
            poly_record = row(integer(1), polygon, binary_array(604, [polygon]))
            load([poly_record], chunk=32768)
            export(table, [poly_record])
            command(f"UPDATE {table} SET v='((1,2),(3,4))' WHERE id=1", tag='UPDATE 1')
            export(ordered, [row(integer(1), integer(2) + doubles(1, 2, 3, 4), binary_array(604, [polygon]))])
            command(f'DROP TABLE {table}')

            command(f'CREATE TABLE {table}(id int PRIMARY KEY, v path, items path[])')
            # Each coordinate list crosses the file reader's 64 KiB boundary.
            long_path = b'\0' + integer(4097) + doubles(-0.25, 1.5) * 4097
            large = row(integer(1), long_path, binary_array(602, [None, long_path]))
            path.write_bytes(HEADER + large + TRAILER)
            command(f"COPY {table} FROM '{path}' (FORMAT binary)", tag='COPY 1')
            export(ordered, [large])
            command('BEGIN', ready=b'T')
            command('SAVEPOINT before_copy', ready=b'T')
            load([row(integer(2), None, None), row(integer(3), b'\1' + integer(0), None)],
                 state='22P03', extended=True, ready=b'E', chunk=7)
            command('ROLLBACK TO before_copy', ready=b'T')
            command('COMMIT')
            export(ordered, [large])
            if review.server:
                # Each field fits the limit in binary and in text. Together
                # their decimal coordinates exceed the per-row text budget.
                wide = b'\1' + integer(200000) + doubles(1.2345678901234567e200, -1.2345678901234567e200) * 200000
                path.write_bytes(HEADER + row(integer(2), None, None) +
                                 row(integer(3), wide, binary_array(602, [wide])) + TRAILER)
                command(f"COPY {table} FROM '{path}' (FORMAT binary)", state='54000')
                export(ordered, [large])
                command('BEGIN', ready=b'T')
                load([row(integer(4), None, None)], ready=b'T')
                review.runner.restart_ours_after_crash(review.server, review.client)
                review.sock = review.server['sock']
                export(ordered, [large], extended=True)
        print('COPY_BINARY_GEOMETRY passed', wire.checks, 'checks')
    finally:
        if not review.server:
            review.client.simple_query(review.sock, 'ROLLBACK')
            review.client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}')
        review.close()


if __name__ == '__main__':
    main()
