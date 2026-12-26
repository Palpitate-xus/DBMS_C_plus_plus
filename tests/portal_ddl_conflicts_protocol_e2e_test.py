#!/usr/bin/env python3
"""Named and unnamed portals holding a table through extended DDL."""
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('portal_ddl_conflicts')
    w = Wire(review.client, review.sock)
    checks, failures = 0, []

    def check(portal, select, ddl, expected=b'55006'):
        nonlocal checks
        suffix = str(checks).encode()
        query = b'query' + suffix
        command = b'command' + suffix
        w.command('BEGIN', 'BEGIN', b'T')

        def bind(name, statement):
            return w.packet(b'B', name + b'\0' + statement + b'\0' + bytes(6))

        # A fresh statement and portal keep the original query open.
        # Check that DDL fails on Execute, after Parse and Bind succeed.
        setup = w.exchange(w.parse(select, query) + bind(portal, query) + w.packet(b'S'))
        assert setup == [(b'1', b''), (b'2', b''), (b'Z', b'T')], (select, setup)
        frames = w.exchange(w.parse(ddl, command) + bind(b'cmd', command) +
                            w.packet(b'E', b'cmd\0' + bytes(4)) + w.packet(b'S'))
        # DROP ... CASCADE may announce the dependent relation before
        # checking whether that relation has an active executor.
        kinds = b''.join(k for k, _ in frames if k != b'N')
        errors = [w.client.diagnostic_fields(body)[b'C'] for k, body in frames if k == b'E']
        ok = kinds == b'12EZ' and errors == [expected] and frames[-1] == (b'Z', b'E')
        if not ok:
            failures.append((portal, select, ddl, expected, kinds, errors, frames[-1]))
        checks += 1
        w.command('ROLLBACK', 'ROLLBACK')

    try:
        w.command('CREATE TABLE held(id int PRIMARY KEY, txt text)', 'CREATE TABLE')
        w.command("INSERT INTO held VALUES(1, 'one')", 'INSERT 0 1')
        w.command('CREATE TABLE base_t(id int)', 'CREATE TABLE')
        w.command('CREATE TABLE kid() INHERITS(base_t)', 'CREATE TABLE')
        w.command('INSERT INTO base_t VALUES (10)', 'INSERT 0 1')
        w.command('INSERT INTO kid VALUES (20)', 'INSERT 0 1')
        w.command('CREATE SCHEMA other', 'CREATE SCHEMA')
        w.command('CREATE TABLE other.fold(id int)', 'CREATE TABLE')
        w.command('INSERT INTO other.fold VALUES (33)', 'INSERT 0 1')
        for portal in (b'p', b''):
            for command in ('TRUNCATE held', 'ALTER TABLE held ADD COLUMN obj int', 'DROP TABLE held'):
                check(portal, 'SELECT id FROM held', command)

        check(b'p', 'SELECT id FROM base_t', 'TRUNCATE kid')
        check(b'p', 'SELECT id FROM base_t', 'DROP TABLE kid')
        check(b'p', 'SELECT id FROM kid', 'ALTER TABLE base_t ADD COLUMN x int')
        check(b'p', 'SELECT id FROM kid', 'DROP TABLE base_t CASCADE')
        check(b'p', 'SELECT id FROM other.fold', 'DROP SCHEMA other CASCADE')
        check(b'p', 'SELECT id FROM other.fold', 'DROP TABLE other.fold, other.missing', b'42P01')
        check(b'p', 'SELECT id FROM other.fold', 'TRUNCATE other.fold, other.missing')
        check(b'p', 'SELECT id FROM other.fold FOR UPDATE', 'TRUNCATE other.fold')
        check(b'p', 'SELECT id FROM held LIMIT 0', 'TRUNCATE held')
        w.query('SELECT id FROM held', rows=[('1',)])
        w.query('SELECT id FROM kid', rows=[('20',)])
        w.query('SELECT id FROM other.fold', rows=[('33',)])
        w.command('DROP TABLE kid', 'DROP TABLE')
        w.command('DROP TABLE base_t', 'DROP TABLE')
        w.command('CREATE TABLE public.abc__def(id int)', 'CREATE TABLE')
        check(b'p', 'SELECT id FROM abc__def', 'TRUNCATE abc__def')
        check(b'p', 'SELECT id FROM abc__def', 'ALTER TABLE abc__def ADD COLUMN x int')
        check(b'p', 'SELECT id FROM abc__def', 'DROP TABLE abc__def')
        w.command('DROP TABLE abc__def', 'DROP TABLE')
        w.command('DROP TABLE held', 'DROP TABLE')
        w.command('DROP TABLE other.fold', 'DROP TABLE')
        w.command('DROP SCHEMA other', 'DROP SCHEMA')
    finally:
        review.close()
    for failure in failures:
        print('Mismatch', failure)
    assert not failures, (len(failures), checks)
    print(f'Portal DDL conflict checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
