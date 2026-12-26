#!/usr/bin/env python3
"""Repeated Describe and Bind after DDL, search_path changes and errors."""
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('prepared_result_revalidation')
    w = Wire(review.client, review.sock)
    checks = 0

    def exchange(request, kinds, *, ready=b'I', state=None, rows=(), tag=None, params=(23,)):
        nonlocal checks
        frames = w.exchange(request + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == kinds, (kinds, frames)
        assert frames[-1] == (b'Z', ready), frames
        errors = [review.client.diagnostic_fields(body)[b'C'] for k, body in frames if k == b'E']
        assert errors == ([] if state is None else [state]), frames
        assert review.client.data_row_values(frames) == list(rows), frames
        assert [body for k, body in frames if k == b'C'] == ([] if tag is None else [tag+b'\0']), frames
        expected = struct.pack('!H', len(params)) + b''.join(struct.pack('!I', oid) for oid in params)
        for kind, body in frames:
            if kind == b't':
                assert body == expected, frames
        checks += 1
        return review.client.row_description_fields(frames) if b'T' in kinds else []

    def describe(name):
        return w.packet(b'D', b'S' + name + b'\0')

    def bind(name, value=b'1'):
        return w.bind(name, (value,), result_format=1)

    def rejected(name, state=b'0A000'):
        # ParameterDescription is already on the wire when revalidation fails.
        exchange(describe(name), b'tEZ', state=state)
        exchange(bind(name) + w.execute(), b'EZ', state=state)

    def check_origin(number, expected):
        fields = exchange(describe(b'pick'), b'tTZ')
        origin = fields[0][1]
        assert origin and fields == [(b'v', origin, number, 1043, -1, 16, 0)], fields
        portal = exchange(bind(b'pick') + w.describe_portal() + w.execute(), b'2TDCZ',
                          rows=([expected],), tag=b'SELECT 1')
        assert portal == [(b'v', origin, number, 1043, -1, 16, 1)], portal
        return origin

    try:
        w.command('CREATE TABLE bind_t(id integer PRIMARY KEY, txt varchar(12))', 'CREATE TABLE')
        w.command("INSERT INTO bind_t VALUES (1,'original')", 'INSERT 0 1')
        exchange(w.parse('SELECT txt AS v FROM bind_t WHERE id=$1', b'pick', (23,)), b'1Z')
        original = check_origin(2, b'original')
        for expr, field in [('id::integer', (original, 1, 23, 4, -1)),
                            ('CAST(id AS int)', (original, 1, 23, 4, -1)),
                            ('id::bigint', (0, 0, 20, 8, -1)),
                            ('txt::varchar(12)', (original, 2, 1043, -1, 16)),
                            ('txt::varchar', (0, 0, 1043, -1, -1))]:
            request = w.parse(f'SELECT {expr} AS v FROM bind_t WHERE id=$1', oids=(23,))
            fields = exchange(request + describe(b''), b'1tTZ')
            assert fields == [(b'v', *field, 0)], (expr, fields)

        w.command('CREATE SCHEMA alternate', 'CREATE SCHEMA')
        w.command('CREATE TABLE alternate.bind_t(txt varchar(12), id integer PRIMARY KEY)', 'CREATE TABLE')
        w.command("INSERT INTO alternate.bind_t VALUES ('another',1)", 'INSERT 0 1')
        w.command('SET search_path=alternate,public', 'SET')
        assert check_origin(1, b'another') != original
        w.command('RESET search_path', 'RESET')
        assert check_origin(2, b'original') == original

        exchange(w.parse('SELECT * FROM bind_t WHERE id=$1', b'all', (23,)), b'1Z')
        w.command('ALTER TABLE bind_t ADD COLUMN extra text', 'ALTER TABLE')
        rejected(b'all')
        assert check_origin(2, b'original') == original
        w.command('ALTER TABLE bind_t DROP COLUMN extra', 'ALTER TABLE')
        fields = exchange(bind(b'all') + w.describe_portal() + w.execute(), b'2TDCZ',
                          rows=([struct.pack('!i', 1), b'original'],), tag=b'SELECT 1')
        assert fields == [(b'id', original, 1, 23, 4, -1, 1), (b'txt', original, 2, 1043, -1, 16, 1)]
        w.command('ALTER TABLE bind_t RENAME COLUMN txt TO renamed', 'ALTER TABLE')
        rejected(b'all')
        w.command('ALTER TABLE bind_t RENAME COLUMN renamed TO txt', 'ALTER TABLE')
        w.command('ALTER TABLE bind_t ALTER COLUMN txt TYPE varchar(13)', 'ALTER TABLE')
        rejected(b'pick')
        w.command('DROP TABLE bind_t', 'DROP TABLE')
        rejected(b'pick', b'42P01')
        w.command('CREATE TABLE bind_t(pad integer, id integer PRIMARY KEY, txt varchar(12))', 'CREATE TABLE')
        w.command("INSERT INTO bind_t VALUES (3,1,'replaced')", 'INSERT 0 1')
        assert check_origin(3, b'replaced') != original

        w.command('BEGIN', 'BEGIN', b'T')
        w.command('SAVEPOINT s', 'SAVEPOINT', b'T')
        exchange(bind(b'pick', b'bad'), b'EZ', state=b'22P02', ready=b'E')
        exchange(describe(b'pick'), b'EZ', state=b'25P02', ready=b'E')
        w.command('ROLLBACK TO SAVEPOINT s', 'ROLLBACK', b'T')
        exchange(describe(b'pick'), b'tTZ', ready=b'T')
        w.command('COMMIT', 'COMMIT')

        # A bad format count must fail at Bind, without Describe or Execute.
        two_formats = struct.pack('!HHH', 2, 0, 1)
        bad = w.packet(b'B', b'\0pick\0' + struct.pack('!HHi', 0, 1, 1) + b'1' + two_formats)
        exchange(bad, b'EZ', state=b'08P01')
        w.command('CREATE SEQUENCE bind_seq', 'CREATE SEQUENCE')
        insert = "INSERT INTO bind_t(id) VALUES (nextval('bind_seq')+10) RETURNING id"
        exchange(w.parse(insert, b'ins'), b'1Z')
        bad = w.packet(b'B', b'\0ins\0' + bytes(4) + two_formats)
        exchange(bad + w.execute(), b'EZ', state=b'08P01')
        w.query("SELECT nextval('bind_seq')", rows=[('1',)])
        # NoData statements have no tuple descriptor to validate against.
        command = w.parse('DELETE FROM bind_t WHERE id=0', b'none')
        command += w.packet(b'B', b'\0none\0' + bytes(4) + two_formats)
        exchange(command + w.describe_portal() + w.execute(), b'12nCZ', tag=b'DELETE 0')
    finally:
        review.close()
    print(f'Prepared result revalidation passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
