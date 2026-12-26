#!/usr/bin/env python3
"""Check simple and bound cast projections against PostgreSQL 18.6."""
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('cast_projection')
    wire = Wire(review.client, review.sock)
    checks = 0

    def check(sql, frames, kinds, field, value):
        nonlocal checks
        assert b''.join(kind for kind, _ in frames) == kinds, (sql, frames)
        assert frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')], (sql, frames)
        for frame in frames:
            if frame[0] == b't':
                assert frame[1] == struct.pack('!HI', 1, 23), (sql, frame)
            if frame[0] == b'T':
                # Statement and portal Describe must agree with the simple query.
                fields = review.client.row_description_fields([frame])
                assert fields == [field], (sql, fields, field)
        assert review.client.data_row_values(frames) == [[value]], (sql, frames, value)
        checks += 1

    try:
        wire.command('CREATE TABLE cast_proj_t(id integer PRIMARY KEY, c character(12), '
                     'v varbit(10), b bit(10))', 'CREATE TABLE')
        wire.command("INSERT INTO cast_proj_t VALUES (1,'abc',B'01110',B'1010101010'),"
                     "(17,'longer',B'1001',B'0101010101')", 'INSERT 0 2')
        source = wire.send_statements('SELECT id FROM cast_proj_t WHERE id=1')
        base, = review.client.row_description_fields(source)
        relation = base[1]
        assert relation > 0 and base == (b'id', relation, 1, 23, 4, -1, 0), source

        # An identity cast keeps the source OID and attribute number. Removing
        # a length constraint or changing the bit width creates an expression.
        for i, (expr, metadata, first, second) in enumerate((
            ('id::pg_catalog.int4', (relation, 1, 23, 4, -1), b'1', b'17'),
            ('c::pg_catalog.bpchar', (0, 0, 1042, -1, -1), b'abc'.ljust(12), b'longer'.ljust(12)),
            ('v::varbit', (0, 0, 1562, -1, -1), b'01110', b'1001'),
            ('b::bit', (0, 0, 1560, -1, 1), b'1', b'0'),
            ('b::pg_catalog.bit', (0, 0, 1560, -1, -1), b'1010101010', b'0101010101'),
            ('(id)::int4', (relation, 1, 23, 4, -1), b'1', b'17'),
            ('($1::integer+1)', (0, 0, 23, 4, -1), b'2', b'18'),
        )):
            field = (b'v', *metadata, 0)
            sql = f'SELECT {expr} AS v FROM cast_proj_t WHERE id=$1'
            simple = sql.replace('$1', '1')
            check(simple, wire.send_statements(simple), b'TDCZ', field, first)

            name = f'cast_{i}'.encode()
            request = wire.parse(sql, name, (23,)) + wire.packet(b'D', b'S' + name + b'\0')
            for key, value, kinds in ((b'1', first, b'1tT2TDCZ'), (b'17', second, b'2TDCZ')):
                request += wire.bind(name, (key,)) + wire.describe_portal() + wire.execute()
                check(sql, wire.exchange(request + wire.packet(b'S')), kinds, field, value)
                request = b''
        wire.command('DROP TABLE cast_proj_t', 'DROP TABLE')
    finally:
        review.close()
    assert checks == 21
    print(f'Cast projection checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
