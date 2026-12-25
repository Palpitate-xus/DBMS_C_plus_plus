"""Real relation OIDs survive rollback, stale counters and a cold catalog."""
import uuid
from pathlib import Path

from compat.numeric_type_review import Review


def main():
    test = Review('oid_allocation')
    suffix = uuid.uuid4().hex[:10]
    first, second, renamed = [prefix + suffix for prefix in ('first_', 'second_', 'renamed_')]

    schema = 'extra_' + suffix
    lookup = f"SELECT oid FROM pg_namespace WHERE nspname='{schema}'"

    def query(sql):
        messages = test.client.simple_query(test.sock, sql)
        rows, state, error, _, _, types = test.runner.decode_wire_result(messages, include_types=True)
        assert not state, (sql, state, error)
        return rows, types, messages

    def identity(name, expected=None):
        rows, types, _ = query(f"SELECT oid FROM pg_class WHERE relname='{name}'")
        assert len(rows) == 1 and types == [26], (name, rows, types)
        oid = int(rows[0][0])
        assert 16384 <= oid <= 0xffffffff, oid
        if expected is not None:
            assert oid == expected, (name, expected, oid)
        assert query(f"SELECT '{name}'::regclass::oid")[:2] == ([[str(oid)]], [26])
        rows, types, messages = query(f"SELECT i FROM {name} WHERE false")
        assert rows == [] and types == [23]
        fields = test.client.row_description_fields(messages)
        assert [(f[1], f[2]) for f in fields] == [(oid, 1)], (name, oid, fields)
        return oid

    def restart(edit=None):
        test.runner.restart_ours_after_crash(test.server, test.client, edit)
        test.sock = test.server['sock']

    try:
        query(f'CREATE TABLE {first}(i integer)')
        # The local harness always starts with an empty database. A supplied
        # reference database can already have allocated other object IDs.
        original = identity(first, 16384 if test.server else None)
        query(f'INSERT INTO {first} VALUES (17)')
        query('BEGIN')
        query(f'CREATE TABLE {second}(i integer)')
        rolled_back = identity(second)
        query('ROLLBACK')
        query(f'CREATE TABLE {second}(i integer)')
        current = identity(second)
        assert original < rolled_back < current, (original, rolled_back, current)
        query(f'ALTER TABLE {first} RENAME TO {renamed}')
        identity(renamed, original)
        if test.server:
            root = Path(test.server['dir']) / 'info' / 'pg_catalog'
            counter = root / '.oid_counter'
            free = root / '.oid_counter.free'

            def stale():
                counter.write_text(str(original) + '\n')
                free.write_text(str(current) + '\n')

            restart(stale)
        query(f'CREATE TABLE {first}(i integer)')
        replacement = identity(first)
        assert replacement > current
        identity(second, current)
        identity(renamed, original)
        assert query(f'SELECT i FROM {renamed}')[:2] == ([['17']], [23])
        # The highest surviving object can be outside pg_class.
        query(f'CREATE SCHEMA {schema}')
        rows, types, _ = query(lookup)
        assert types == [26] and len(rows) == 1
        namespace = int(rows[0][0])
        assert namespace > replacement
        if test.server:
            restart(counter.unlink)
        query(f'DROP TABLE {second}')
        query(f'CREATE TABLE {second}(i integer)')
        latest = identity(second)
        assert latest > namespace
        if test.server:
            restart()
        identity(second, latest)
        identity(first, replacement)
        identity(renamed, original)
        assert query(lookup)[:2] == ([[str(namespace)]], [26])
        print('OID_ALLOCATION_COMPLETE', original, rolled_back, current, replacement, namespace, latest)
    finally:
        if test.server is None:
            test.client.simple_query(test.sock, 'ROLLBACK')
            for name in (first, second, renamed):
                test.client.simple_query(test.sock, f'DROP TABLE IF EXISTS {name}')
            test.client.simple_query(test.sock, f'DROP SCHEMA IF EXISTS {schema}')
        test.close()


if __name__ == '__main__':
    main()
