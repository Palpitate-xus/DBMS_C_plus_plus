#!/usr/bin/env python3
"""A bound range survives a new earlier search-path match and legal renames."""
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('bound_range')
    w = Wire(review.client, review.sock)
    failures = []
    checks = 0

    def check(select, changes, expected=b'one', *, path=None, portal=b'p'):
        nonlocal checks
        w.command('BEGIN', 'BEGIN', b'T')
        if path:
            w.command('SET search_path=' + path, 'SET', b'T')
        name = b's' + str(checks).encode()

        def bind(target, statement):
            return w.packet(b'B', target + b'\0' + statement + b'\0' + bytes(6))

        def run(target):
            return w.packet(b'E', target + b'\0' + bytes(4))

        setup = w.exchange(w.parse(select, name) + bind(portal, name) + w.packet(b'S'))
        assert setup == [(b'1', b''), (b'2', b''), (b'Z', b'T')], (select, setup)
        for index, sql in enumerate(changes):
            command = b'cmd' + str(checks).encode() + b'_' + str(index).encode()
            frames = w.exchange(w.parse(sql, command) + bind(command, command) +
                                run(command) + w.packet(b'S'))
            assert b''.join(k for k, _ in frames) == b'12CZ', (sql, frames)
            assert frames[-1] == (b'Z', b'T'), frames
        frames = w.exchange(run(portal) + w.packet(b'S'))
        if not (b''.join(k for k, _ in frames) == b'DCZ' and
                w.client.data_row_values(frames) == [[expected]] and
                frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'T')]):
            failures.append((select, portal, changes, frames))
        checks += 1
        w.command('ROLLBACK', 'ROLLBACK')

    try:
        w.command('CREATE TABLE held(id int, txt text)', 'CREATE TABLE')
        w.command("INSERT INTO held VALUES(1,'one')", 'INSERT 0 1')
        w.command('CREATE SCHEMA other', 'CREATE SCHEMA')
        check('SELECT id FROM held', ['CREATE TEMP TABLE held(id int)'], b'1')
        check('SELECT id FROM held', ['CREATE TABLE other.held(id int)'], b'1', path='other,public')
        rename = ['ALTER TABLE held RENAME COLUMN txt TO value']
        for source in ('held AS h(k)', 'ONLY (held)', 'ONLY (held) AS h',
                       'held*', 'held AS h', 'held'):
            target = 'h.txt' if ' AS h' in source else 'txt'
            check('SELECT ' + target + ' FROM ' + source, rename)
        check('SELECT txt FROM held', rename, portal=b'')
        check('SELECT txt FROM held', ['ALTER TABLE held SET SCHEMA other'])
        swap = ['ALTER TABLE held RENAME COLUMN id TO x',
                'ALTER TABLE held RENAME COLUMN txt TO id',
                'ALTER TABLE held RENAME COLUMN x TO txt']
        check('SELECT txt FROM held', swap)
        check('SELECT txt FROM held AS h(k)', swap)
        w.command('DROP TABLE held', 'DROP TABLE')
        w.command('DROP SCHEMA other', 'DROP SCHEMA')
    finally:
        review.close()
    for failure in failures:
        print('Mismatch', failure)
    assert not failures, (len(failures), checks)
    print(f'Portal bound range checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
