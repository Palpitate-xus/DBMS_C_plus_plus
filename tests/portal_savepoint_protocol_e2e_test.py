#!/usr/bin/env python3
"""Bind ownership, savepoint recovery and portal position against PostgreSQL 18.6."""
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('portal_savepoint')
    w = Wire(review.client, review.sock)
    checks = 0

    def exchange(packet, kinds, *, state=None, ready=b'T', tags=(), rows=()):
        nonlocal checks
        frames = w.exchange(packet + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == kinds, frames
        assert frames[-1] == (b'Z', ready), frames
        errors = [review.client.diagnostic_fields(body)[b'C'] for k, body in frames if k == b'E']
        assert errors == ([] if state is None else [state]), frames
        assert [body for k, body in frames if k == b'C'] == [tag + b'\0' for tag in tags], frames
        assert review.client.data_row_values(frames) == [[v] for v in rows], frames
        for frame in frames:
            if frame[0] == b'T':
                assert review.client.row_description_fields([frame]) == [(b'v', 0, 0, 23, 4, -1, 0)], frame
        checks += 1

    def sql(statement, tag, ready=b'T'):
        w.command(statement, tag, ready)

    def bind(portal, value=b'1', statement=b'rows'):
        body = portal + b'\0' + statement + b'\0'
        if value is None:
            body += bytes(6)
        else:
            body += struct.pack('!HHi', 0, 1, len(value)) + value + bytes(2)
        return w.packet(b'B', body)

    def utility(portal, statement):
        return w.parse(statement) + bind(portal, None, b'') + execute(portal)

    def describe(portal):
        return w.packet(b'D', b'P' + portal + b'\0')

    def execute(portal, count=0):
        return w.packet(b'E', portal + b'\0' + struct.pack('!I', count))

    def missing(portal, recovery, *, run=False):
        exchange(execute(portal) if run else describe(portal), b'EZ', state=b'34000', ready=b'E')
        sql('ROLLBACK TO SAVEPOINT ' + recovery, 'ROLLBACK')

    try:
        # Parse replaces the unnamed statement, but not a bound portal.
        sql('BEGIN', 'BEGIN')
        exchange(w.parse('SELECT 1 AS v') + w.bind(), b'12Z')
        exchange(w.parse('SELECT 2 AS v') + w.describe_portal() + w.execute(),
                 b'1TDCZ', rows=(b'1',), tags=(b'SELECT 1',))
        sql('ROLLBACK', 'ROLLBACK', b'I')
        sql('CREATE TABLE sp_source(id int PRIMARY KEY)', 'CREATE TABLE', b'I')
        sql('INSERT INTO sp_source VALUES (1),(2),(3)', 'INSERT 0 3', b'I')
        select = 'SELECT id + $1 AS v FROM sp_source ORDER BY id'
        exchange(w.parse(select, b'rows', (23,)), b'1Z', ready=b'I')
        sql('BEGIN', 'BEGIN')
        exchange(bind(b'outer') + bind(b'reused'), b'22Z')
        sql('SAVEPOINT s', 'SAVEPOINT')
        exchange(execute(b'outer', 1), b'DsZ', rows=(b'2',))
        exchange(bind(b'middle') + w.packet(b'C', b'Preused\0') + bind(b'reused', b'4'), b'232Z')
        sql('SAVEPOINT s', 'SAVEPOINT')
        exchange(bind(b'inner') + execute(b'inner', 1), b'2DsZ', rows=(b'2',))
        sql('SAVEPOINT nested', 'SAVEPOINT')
        exchange(bind(b'child'), b'2Z')
        sql('RELEASE nested', 'RELEASE')
        exchange(describe(b'child'), b'TZ')
        sql('ROLLBACK TO s', 'ROLLBACK')
        exchange(describe(b'middle') + describe(b'reused'), b'TTZ')
        missing(b'child', 's')
        missing(b'inner', 's', run=True)
        sql('RELEASE SAVEPOINT s', 'RELEASE')
        sql('ROLLBACK WORK TO SAVEPOINT s', 'ROLLBACK')
        missing(b'middle', 's')
        missing(b'reused', 's')
        # Rolling back never rewinds the outer cursor and never reopens a closed portal.
        exchange(execute(b'outer'), b'DDCZ', tags=(b'SELECT 2',), rows=(b'3', b'4'))
        exchange(bind(b'reused') + execute(b'reused', 1), b'2DsZ', rows=(b'2',))
        sql('ROLLBACK TO s', 'ROLLBACK')
        missing(b'reused', 's')
        sql('ROLLBACK', 'ROLLBACK', b'I')

        # Bind before a savepoint, then run ROLLBACK TO using another portal
        # created inside it. The very next message must see the new list.
        sql('BEGIN', 'BEGIN')
        exchange(w.parse('ROLLBACK TO "same name"', b'recover') +
                 bind(b'older', None, b'recover'), b'12Z')
        exchange(utility(b'point', 'SAVEPOINT "same name"'), b'12CZ', tags=(b'SAVEPOINT',))
        exchange(bind(b'gone') + bind(b'rollback', None, b'recover') +
                 execute(b'rollback') + describe(b'rollback'), b'22CEZ',
                 tags=(b'ROLLBACK',), state=b'34000', ready=b'E')
        exchange(describe(b'gone'), b'EZ', state=b'34000', ready=b'E')
        exchange(execute(b'older') + describe(b'older') + describe(b'point'),
                 b'CnnZ', tags=(b'ROLLBACK',))
        exchange(execute(b'older'), b'EZ', state=b'55000', ready=b'E')
        sql('ROLLBACK TO "same name"', 'ROLLBACK')
        exchange(bind(b'kept') + utility(b'release', 'RELEASE "same name"'),
                 b'212CZ', tags=(b'RELEASE',))
        sql('SAVEPOINT z', 'SAVEPOINT')
        exchange(bind(b'recent') + bind(b'bad', b'oops'), b'2EZ', state=b'22P02', ready=b'E')
        exchange(describe(b'recent'), b'EZ', state=b'25P02', ready=b'E')
        exchange(describe(b'bad'), b'nZ', ready=b'E')
        exchange(utility(b'undo', 'ROLLBACK TO z') + describe(b'kept'), b'12CTZ', tags=(b'ROLLBACK',))
        for name in (b'bad', b'undo', b'recent'):
            missing(name, 'z')
        exchange(bind(b'bad') + bind(b'recent'), b'22Z')
        sql('ROLLBACK AND CHAIN', 'ROLLBACK')
        sql('SAVEPOINT z', 'SAVEPOINT')
        missing(b'kept', 'z')
        missing(b'bad', 'z')
        sql('ROLLBACK', 'ROLLBACK', b'I')

        # End the block in the middle of a single extended-query packet.
        for command in ('COMMIT', 'ROLLBACK'):
            sql('BEGIN', 'BEGIN')
            exchange(bind(b'old') + utility(b'end', command) + describe(b'old'),
                     b'212CEZ', tags=(command.encode(),), state=b'34000', ready=b'I')
        sql('DROP TABLE sp_source', 'DROP TABLE', b'I')
    finally:
        review.close()
    print(f'Portal savepoint lifecycle checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
