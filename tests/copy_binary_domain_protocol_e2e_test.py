#!/usr/bin/env python3
"""Binary COPY of domains over scalars and arrays, including constraint effects."""
from pathlib import Path
import tempfile
import uuid

from array_binary_result_protocol_e2e_test import binary_array
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def check_domain_array_copy(review):
    wire = BinaryCopy(review, 'shipments')
    sql = wire.command
    sql('CREATE DOMAIN public.piece AS integer CHECK(VALUE>0)')
    sql('CREATE DOMAIN public.label AS text NOT NULL')
    sql('CREATE TABLE shipments(id integer PRIMARY KEY, pieces public.piece[], names public.label[])')

    def oid(name):
        reply = review.client.simple_query(review.sock, f"SELECT oid FROM pg_type WHERE typname='{name}' AND typtype='d'")
        rows, state = review.runner.decode_wire_result(reply)[:2]
        assert not state and len(rows) == 1, reply
        return int(rows[0][0])

    piece, label = oid('piece'), oid('label')
    grid = binary_array(piece, [integer(1), None, integer(3), integer(4)], [(2, -1), (2, 4)])
    names = binary_array(label, [b'NULL', b'', b'a,b', '中文'.encode()])
    records = [row(integer(1), grid, names), row(integer(2), None, binary_array(label, []))]
    for extended in (False, True):
        wire.load(records, extended=extended)
        wire.export('shipments', records, extended=extended)
        wire.export('(SELECT id,pieces,names FROM shipments ORDER BY id)', records, extended=extended)
        wire.export('shipments (names,pieces)', [row(names, grid), row(binary_array(label, []), None)],
                    width=2, extended=extended)
        sql('TRUNCATE shipments')
        for bad, state in [
                (row(integer(3), binary_array(piece, [integer(0)]), names), '23514'),
                (row(integer(3), grid, binary_array(label, [None])), '23502')]:
            wire.load([records[0], bad], extended=extended, state=state)
            sql('SELECT id FROM shipments', rows=[])
        # Type numbers assigned in the sender's catalog need not match ours.
        wire.load([row(integer(4), binary_array(piece + 500, [integer(4)]), None)], extended=extended)
        wire.export('shipments', [row(integer(4), binary_array(piece, [integer(4)]), None)], extended=extended)
        sql('TRUNCATE shipments')
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / 'shipments.bin'
        path.write_bytes(HEADER + b''.join(records) + TRAILER)
        sql(f"COPY shipments FROM '{path}' (FORMAT binary)", tag='COPY 2')
        dest = Path(tmp) / 'export.bin'
        sql(f"COPY shipments TO '{dest}' (FORMAT binary)", tag='COPY 2')
        assert dest.read_bytes() == path.read_bytes()
    sql('DROP TABLE shipments')
    sql('DROP DOMAIN public.label')
    sql('DROP DOMAIN public.piece')
    print('COPY domain element checks', wire.checks)


def main():
    review = Review('COPY_BINARY_DOMAIN')
    table = 'dc_' + uuid.uuid4().hex[:12]
    wire = BinaryCopy(review, table)
    command, load, export = wire.command, wire.load, wire.export
    positive, digit, pair, counted, seq = (table + s for s in ('pos', 'digit', 'pair', 'counted', 'seq'))
    grid = binary_array(23, [integer(-1), None], [(1, -2), (2, 3)])
    records = [row(integer(1), integer(5), grid), row(integer(2), integer(9), None)]
    ordered = f'(SELECT id,d,a FROM {table} ORDER BY id)'
    try:
        command(f'CREATE DOMAIN {positive} AS INT NOT NULL CHECK (VALUE > 0)')
        command(f'CREATE DOMAIN {digit} AS {positive} CHECK (VALUE < 10)')
        command(f'CREATE DOMAIN {pair} AS INT[] CHECK (cardinality(VALUE) = 2)')
        command(f'CREATE TABLE {table}(id int PRIMARY KEY, d {digit} CHECK (d <> 7), a {pair})')
        for extended in (False, True):
            load(records, extended=extended)
            export(table, records, extended=extended)
            export(ordered, records, extended=extended)
            export(f'(SELECT d,a FROM {table} WHERE id<0)', [], width=2, extended=extended)
            export(f'{table} (a,d)', [row(grid, integer(5)), row(None, integer(9))],
                   width=2, extended=extended)
            command(f'TRUNCATE {table}')
            for scalar, array, state in [
                    (None, grid, '23502'), (integer(0), grid, '23514'),
                    (integer(10), grid, '23514'), (integer(7), grid, '23514'),
                    (integer(1), binary_array(23, []), '23514'),
                    (integer(1), binary_array(23, [integer(2)]), '23514'),
                    (integer(1), binary_array(20, []), '42804'),
                    (b'x', grid, '08P01'),
                    (None, b'x', '23502'), (integer(-1), b'x', '23514'),
                    (integer(1), b'x', '08P01')]:
                load([records[0], row(integer(3), scalar, array)], state=state, extended=extended)
                export(table, [])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'domain.bin'
            raw = HEADER + b''.join(records) + TRAILER
            path.write_bytes(raw)
            command(f"COPY {table} FROM '{path}' (FORMAT binary)", tag='COPY 2')
            path.unlink()
            command(f"COPY {ordered} TO '{path}' (FORMAT binary)", tag='COPY 2')
            assert path.read_bytes() == raw
            path.write_bytes(HEADER + row(integer(3), integer(1), grid) +
                             row(integer(4), integer(-2), None) + TRAILER)
            command(f"COPY {table} FROM '{path}' (FORMAT binary)", state='23514')
            export(ordered, records)
            # EOF inside the length of the third field, after the domain value.
            for value, state in [(None, '23502'), (integer(-3), '23514'), (integer(1), '22P04')]:
                path.write_bytes(HEADER + row(integer(3), value, None)[:-2])
                command(f"COPY {table} FROM '{path}' (FORMAT binary)", state=state)
                export(ordered, records)
        command('BEGIN', ready=b'T')
        command('SAVEPOINT s', ready=b'T')
        load([row(None, integer(4), integer(3)), row(grid, None, integer(4))],
             columns=' (a,d,id)', state='23502', extended=True, ready=b'E')
        command('ROLLBACK TO s', ready=b'T')
        command('COMMIT')
        export(ordered, records)
        if review.server:
            command('BEGIN', ready=b'T')
            load([row(integer(3), integer(4), grid)], ready=b'T')
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server['sock']
            export(ordered, records)
            load([row(integer(3), integer(10), None)], state='23514')
        command(f'DROP TABLE {table}')
        command(f'CREATE SEQUENCE {seq} START WITH 100')
        command(f"CREATE DOMAIN {counted} AS INT CHECK (nextval('{seq}') > 0 AND VALUE > 0)")
        command(f'CREATE TABLE {table}(id int, d {counted}, a {pair}, x {digit} DEFAULT 3)')
        load(records, columns=' (id,d,a)')
        command(f"SELECT nextval('{seq}')", rows=[['102']])
        load([row(integer(3), integer(1), b'x')], columns=' (id,d,a)', state='08P01')
        command(f"SELECT nextval('{seq}')", rows=[['104']])
        command(f'SELECT x FROM {table} ORDER BY id', rows=[['3'], ['3']])
        command(f'DROP TABLE {table}')
        command(f'CREATE TABLE {table}(id int, a {digit}, b {digit})')
        load([row(integer(1), integer(1), integer(2))])
        command(f"ALTER DOMAIN {digit} ADD CONSTRAINT more_than_one CHECK (VALUE > 1) NOT VALID")
        load([row(integer(2), integer(3), integer(1))], state='23514')
        command(f'ALTER DOMAIN {digit} DROP CONSTRAINT more_than_one')
        load([row(integer(2), integer(3), integer(1))])
        command(f'SELECT id,a,b FROM {table} ORDER BY id', rows=[['1', '1', '2'], ['2', '3', '1']])
        command(f'DROP TABLE {table}')
        command(f'CREATE DOMAIN {table}label AS text CHECK (length(VALUE) <= 3)')
        command(f'CREATE TABLE {table}(id int, a {table}label, b {table}label)')
        text_rows = [row(integer(1), '北京'.encode(), b''), row(integer(2), None, b'xyz')]
        load(text_rows)
        export(f'(SELECT * FROM {table} ORDER BY id)', text_rows)
        load([row(integer(3), b'bad!', b'ok')], state='23514')
        export(table, text_rows)
        command(f'DROP TABLE {table}')

        # Identical CHECK syntax must be evaluated with the current type,
        # value and null flag. The two columns use different binary widths.
        small, wide = table + 'small', table + 'wide'
        for name, typ in [(small, 'smallint'), (wide, 'bigint')]:
            command(f'CREATE DOMAIN {name} AS {typ} CHECK (VALUE IS NULL OR VALUE > 0)')
        command(f'CREATE TABLE {table}(id int PRIMARY KEY, a {small}, b {wide})')
        varied = [row(integer(i), None if i % 3 == 0 else i.to_bytes(2, 'big'),
                      None if i % 4 == 0 else (2**40 + i).to_bytes(8, 'big'))
                  for i in range(1, 33)]
        for a, b in [(bytes(2), None), (None, bytes(8))]:
            load([*varied, row(integer(33), a, b)], state='23514', chunk=17)
            export(table, [])
        load(varied, extended=True, chunk=31)
        export(f'(SELECT * FROM {table} ORDER BY id)', varied)
        command(f'DROP TABLE {table}')

        # A sequence in an array CHECK runs once for each supplied value.
        command(f"CREATE DOMAIN {table}items AS int[] CHECK (nextval('{seq}') > 0)")
        command(f'CREATE TABLE {table}(id int, a {table}items, b {pair})')
        load([row(integer(i), grid, grid) for i in range(1, 9)])
        command(f"SELECT nextval('{seq}')", rows=[['113']])
        load([row(integer(9), grid, grid), row(integer(10), grid, binary_array(23, []))],
             state='23514', extended=True)
        command(f"SELECT nextval('{seq}')", rows=[['116']])
        command(f'SELECT count(*) FROM {table}', rows=[['8']])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'checks.csv'
            path.write_text('9,"{1,2}","{3,4}"\n10,"{5,6}","{7}"\n11,"{8,9}","{10,11}"\n')
            command(f"COPY {table} FROM '{path}' (FORMAT csv, ON_ERROR ignore)", tag='COPY 2')
            command(f"SELECT nextval('{seq}')", rows=[['120']])
            command(f'SELECT id FROM {table} WHERE id>8 ORDER BY id', rows=[['9'], ['11']])
        check_domain_array_copy(review)
        print('COPY_BINARY_DOMAIN passed', wire.checks, 'checks')
    finally:
        if not review.server:
            for sql in ['ROLLBACK', f'DROP TABLE IF EXISTS {table}',
                        *(f'DROP DOMAIN IF EXISTS {table}{suffix}' for suffix in ('label', 'small', 'wide', 'items')),
                        *(f'DROP DOMAIN IF EXISTS {name}' for name in (counted, pair, digit, positive)),
                        f'DROP SEQUENCE IF EXISTS {seq}']:
                review.client.simple_query(review.sock, sql)
        review.close()


if __name__ == '__main__':
    main()
