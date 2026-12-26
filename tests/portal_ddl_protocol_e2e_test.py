#!/usr/bin/env python3
"""Named portals keep direct table references until Close or transaction end."""
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('portal_ddl')
    w = Wire(review.client, review.sock)
    checks = 0

    def exchange(packet, kinds, *, ready=b'T', state=None, rows=(), tags=()):
        nonlocal checks
        frames = w.exchange(packet + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == kinds, frames
        assert frames[-1] == (b'Z', ready), frames
        errors = [w.client.diagnostic_fields(body)[b'C'] for k, body in frames if k == b'E']
        assert errors == ([] if state is None else [state]), frames
        assert [body for k, body in frames if k == b'C'] == [tag + b'\0' for tag in tags], frames
        assert w.client.data_row_values(frames) == [[v] for v in rows], frames
        checks += 1

    def bind(portal, statement=b's'):
        return w.packet(b'B', portal + b'\0' + statement + b'\0' + bytes(6))

    def run(portal, count=0):
        return w.packet(b'E', portal + b'\0' + struct.pack('!I', count))

    def close(portal):
        return w.packet(b'C', b'P' + portal + b'\0')

    def blocked(sql, extended=False):
        nonlocal checks
        if extended:
            exchange(w.parse(sql) + bind(b'cmd', b'') + run(b'cmd'),
                     b'12EZ', ready=b'E', state=b'55006')
        else:
            w.query(sql, tag=None, state='55006', ready=b'E')
            checks += 1
        w.command('ROLLBACK TO saved', 'ROLLBACK', b'T')

    try:
        w.command('CREATE SCHEMA extra', 'CREATE SCHEMA')
        w.command('CREATE TABLE held(id int PRIMARY KEY, txt text)', 'CREATE TABLE')
        w.command('CREATE TABLE extra.held(id int PRIMARY KEY)', 'CREATE TABLE')
        w.command("INSERT INTO held VALUES (1,'one'), (2,'two')", 'INSERT 0 2')
        w.command('INSERT INTO extra.held VALUES (99)', 'INSERT 0 1')
        exchange(w.parse('SELECT id FROM held ORDER BY id', b's'), b'1Z', ready=b'I')
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(bind(b'p') + bind(b'q'), b'22Z')
        w.command('SAVEPOINT saved', 'SAVEPOINT', b'T')

        # Both unstarted and suspended queries retain their relations.
        blocked('DROP TABLE IF EXISTS public.held CASCADE')
        blocked('ALTER TABLE held ADD COLUMN extra text')
        blocked('TRUNCATE TABLE ONLY public.held', extended=True)
        exchange(run(b'p', 1), b'DsZ', rows=(b'1',))
        blocked('ALTER TABLE public.held ALTER COLUMN txt TYPE varchar(42)')
        blocked('ALTER TABLE held DROP COLUMN txt', extended=True)
        blocked('TRUNCATE extra.held, held')
        w.query('SELECT id FROM extra.held', rows=[('99',)], ready=b'T')

        # A same-named table in another schema is unrelated. A column
        # rename is a separate operation in PostgreSQL and remains legal.
        w.command('TRUNCATE extra.held', 'TRUNCATE TABLE', b'T')
        w.command('ALTER TABLE held RENAME COLUMN txt TO body', 'ALTER TABLE', b'T')
        w.command('ROLLBACK TO saved', 'ROLLBACK', b'T')
        exchange(close(b'q') + run(b'p'), b'3DCZ', rows=(b'2',), tags=(b'SELECT 1',))

        # The completed query still holds the table, even after closing
        # its generating statement. A later Close releases the last owner.
        exchange(w.packet(b'C', b'Ss\0'), b'3Z')
        blocked('DROP TABLE extra.held, public.held')
        blocked('TRUNCATE held')
        blocked('ALTER TABLE held ADD COLUMN x int', extended=True)
        exchange(close(b'p'), b'3Z')
        w.command('ALTER TABLE held ADD COLUMN x int', 'ALTER TABLE', b'T')
        w.command('TRUNCATE held', 'TRUNCATE TABLE', b'T')
        w.command('DROP TABLE held', 'DROP TABLE', b'T')
        w.command('ROLLBACK', 'ROLLBACK')
        w.query('SELECT id FROM held ORDER BY id', rows=[('1',), ('2',)], tag='SELECT 2')

        # Renaming a table or column is legal. Delayed execution must
        # resolve old spellings by the bound positions, even if a new
        # object now occupies the original name.
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(w.parse('SELECT id FROM held WHERE id=1', b'orig') +
                 w.parse('SELECT h.id FROM held AS h WHERE h.id=2', b'aliased') +
                 bind(b'first', b'orig') + bind(b'second', b'aliased'), b'1122Z')
        w.command('ALTER TABLE held RENAME COLUMN id TO changed_id', 'ALTER TABLE', b'T')
        exchange(run(b'second'), b'DCZ', rows=(b'2',), tags=(b'SELECT 1',))
        w.command('ALTER TABLE held RENAME TO renamed', 'ALTER TABLE', b'T')
        w.command('CREATE TABLE held(id integer)', 'CREATE TABLE', b'T')
        exchange(run(b'first'), b'DCZ', rows=(b'1',), tags=(b'SELECT 1',))
        w.command('ROLLBACK', 'ROLLBACK')
        w.query('SELECT id FROM held ORDER BY id', rows=[('1',), ('2',)], tag='SELECT 2')

        w.command('BEGIN', 'BEGIN', b'T')
        for i, source in enumerate(('held AS h(key)', 'ONLY (held)', 'held*', 'ONLY (held) AS h')):
            name = f'range{i}'.encode()
            exchange(w.parse(f'SELECT txt FROM {source} WHERE ' +
                             ('key=1' if i == 0 else 'id=1'), name) + bind(name, name), b'12Z')
        w.command('ALTER TABLE held RENAME COLUMN txt TO changed_txt', 'ALTER TABLE', b'T')
        for i in range(4):
            exchange(run(f'range{i}'.encode()), b'DCZ', rows=(b'one',), tags=(b'SELECT 1',))
        w.command('ROLLBACK', 'ROLLBACK')

        # Even with an unchanged search_path a new temporary relation
        # takes precedence for fresh SQL, but never for the bound scan.
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(bind(b'before_temp', b'orig'), b'2Z')
        w.command('CREATE TEMP TABLE held(id integer)', 'CREATE TABLE', b'T')
        w.command('INSERT INTO held VALUES (99)', 'INSERT 0 1', b'T')
        w.query('SELECT id FROM held', rows=[('99',)], ready=b'T')
        exchange(run(b'before_temp'), b'DCZ', rows=(b'1',), tags=(b'SELECT 1',))
        w.command('ROLLBACK', 'ROLLBACK')

        # Savepoint cleanup also releases a portal that never executed.
        w.command('BEGIN', 'BEGIN', b'T')
        w.command('SAVEPOINT saved', 'SAVEPOINT', b'T')
        exchange(w.parse('SELECT id FROM held', b's') + bind(b'gone'), b'12Z')
        w.command('ROLLBACK TO saved', 'ROLLBACK', b'T')
        w.command('TRUNCATE held', 'TRUNCATE TABLE', b'T')
        w.command('COMMIT', 'COMMIT')
        w.command('DROP TABLE held', 'DROP TABLE')
        w.command('DROP TABLE extra.held', 'DROP TABLE')
        w.command('DROP SCHEMA extra', 'DROP SCHEMA')

        # The held relation need not appear in the TRUNCATE target list.
        w.command('CREATE TABLE parent_t(id integer PRIMARY KEY)', 'CREATE TABLE')
        w.command('CREATE TABLE child_t(id integer REFERENCES parent_t(id))', 'CREATE TABLE')
        w.command('INSERT INTO parent_t VALUES (9)', 'INSERT 0 1')
        w.command('INSERT INTO child_t VALUES (9)', 'INSERT 0 1')
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(w.parse('SELECT id FROM child_t', b'child') + bind(b'active', b'child'), b'12Z')
        w.command('SAVEPOINT saved', 'SAVEPOINT', b'T')
        frames = w.send_statements('TRUNCATE parent_t CASCADE')
        assert [k for k, _ in frames] == [b'N', b'E', b'Z'], frames
        assert b'child_t' in w.client.diagnostic_fields(frames[0][1])[b'M'], frames
        assert w.client.diagnostic_fields(frames[1][1])[b'C'] == b'55006', frames
        assert frames[-1] == (b'Z', b'E'), frames
        checks += 1
        w.command('ROLLBACK TO saved', 'ROLLBACK', b'T')
        exchange(run(b'active') + close(b'active'), b'DC3Z', rows=(b'9',), tags=(b'SELECT 1',))
        w.query('SELECT id FROM parent_t', rows=[('9',)], ready=b'T')
        w.command('ROLLBACK', 'ROLLBACK')
    finally:
        review.close()
    print(f'Portal DDL checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
