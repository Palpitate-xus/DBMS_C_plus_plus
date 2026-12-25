"""Check real table, row and array identities through SQL and the wire."""
import uuid

from compat.numeric_type_review import Review


def main():
    test = Review('table_row_type')
    suffix = uuid.uuid4().hex[:10]
    first, renamed, schema, taken = [prefix + suffix for prefix in ('book_', 'title_', 's_', 'cost_')]

    def query(sql, expected=None):
        messages = test.client.simple_query(test.sock, sql)
        rows, state, error, _, _, types = test.runner.decode_wire_result(messages, include_types=True)
        assert state == expected, (sql, state, error, expected)
        return rows, types

    def identity(name, array_name, space='public', previous=None):
        table = name if space == 'public' else f'{space}.{name}'
        rows, types = query(f"SELECT oid,reltype,relowner FROM pg_class WHERE oid='{table}'::regclass::oid")
        assert types == [26, 26, 26] and len(rows) == 1, (table, rows, types)
        rel, record, owner = rows[0]
        rows, types = query(
            "SELECT oid,typname,typrelid,typarray,typelem,typowner,typlen,typbyval,"
            "typtype,typcategory,typalign,typstorage FROM pg_type "
            f"WHERE oid={record} OR typelem={record} ORDER BY oid")
        assert types == [26, 19, 26, 26, 26, 26, 21, 16, 18, 18, 18, 18], types
        assert len(rows) == 2, rows
        array = rows[0][0]
        assert rows == [
            [array, array_name, '0', '0', record, owner, '-1', 'f', 'b', 'A', 'd', 'x'],
            [record, name, rel, array, '0', owner, '-1', 'f', 'c', 'C', 'd', 'x']], rows
        assert int(rel) < int(array) < int(record)
        ids = rel, array, record
        if previous is not None:
            assert previous == ids, (previous, ids)
        assert query(f"SELECT '{table}'::regtype::oid, '{table}[]'::regtype::oid") == (
            [[record, array]], [26, 26])
        assert query("SELECT typinput::oid,typoutput::oid,typreceive::oid,typsend::oid,typanalyze::oid "
                     f"FROM pg_type WHERE oid IN ({record},{array}) ORDER BY oid") == (
            [['750', '751', '2400', '2401', '3816'], ['2290', '2291', '2402', '2403', '0']], [26] * 5)
        edges, types = query("SELECT objid,refclassid,refobjid,deptype FROM pg_depend "
                             f"WHERE classid=1247 AND objid IN ({array},{record}) ORDER BY objid")
        assert types == [26, 26, 26, 18] and edges == [
            [array, '1247', record, 'i'], [record, '1259', rel, 'i']], edges
        return ids

    def restart():
        if test.server:
            test.runner.restart_ours_after_crash(test.server, test.client)
            test.sock = test.server['sock']

    try:
        query(f'CREATE TABLE {first}(i integer)')
        original = identity(first, '_' + first)
        query(f'INSERT INTO {first} VALUES(42)')
        query(f'DROP TYPE {first}', '2BP01')
        query(f'DROP TYPE _{first}', '2BP01')
        query('BEGIN')
        query(f'ALTER TABLE {first} RENAME TO {renamed}')
        identity(renamed, '_' + renamed, previous=original)
        query('ROLLBACK')
        identity(first, '_' + first, previous=original)

        # A real table can claim the name previously given to the array.
        query(f'CREATE TABLE _{first}(j integer)')
        identity(first, '__' + first, previous=original)
        other = identity('_' + first, '__' + first + '_1')
        query(f'CREATE DOMAIN {taken} AS integer')
        query(f'CREATE TABLE {taken}(i integer)', '42710')
        query(f'ALTER TABLE {first} RENAME TO {taken}', '42710')
        assert query(f'SELECT i FROM {first}') == ([['42']], [23])
        query(f'ALTER TABLE {first} RENAME TO {renamed}')
        query(f'CREATE SCHEMA {schema}')
        query(f'ALTER TABLE {renamed} SET SCHEMA {schema}')
        restart()
        identity(renamed, '_' + renamed, schema, original)
        identity('_' + first, '__' + first + '_1', previous=other)
        assert query(f'SELECT i FROM {schema}.{renamed}') == ([['42']], [23])
        query('BEGIN')
        query(f'DROP TABLE {schema}.{renamed}')
        query('ROLLBACK')
        identity(renamed, '_' + renamed, schema, original)
        query(f'DROP TABLE {schema}.{renamed}')
        restart()
        _, array, record = original
        assert query(f'SELECT oid FROM pg_type WHERE oid IN ({array},{record})') == ([], [26])
        assert query(f'SELECT objid FROM pg_depend WHERE classid=1247 AND objid IN ({array},{record})') == ([], [26])
        identity('_' + first, '__' + first + '_1', previous=other)
        query(f'CREATE TABLE {schema}.{renamed}(i integer)')
        replacement = identity(renamed, '_' + renamed, schema)
        assert set(original).isdisjoint(replacement)
        print('TABLE_ROW_TYPE_COMPLETE', original, other, replacement)
    finally:
        if not test.server:
            for sql in ['ROLLBACK', f'DROP SCHEMA IF EXISTS {schema} CASCADE',
                        f'DROP TABLE IF EXISTS {first},_{first},{renamed},{taken}',
                        f'DROP DOMAIN IF EXISTS {taken}']:
                test.client.simple_query(test.sock, sql)
        test.close()


if __name__ == '__main__':
    main()
