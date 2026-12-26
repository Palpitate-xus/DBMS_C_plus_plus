"""Keep all columns of REFERENCES and propagate the definition SQLSTATE."""
import uuid

from compat.numeric_type_review import Review


def numeric_keys(query, absent, parent, child):
    # Rows are parent types. Each set lists the child types accepted by PG 18.
    ints = ("smallint", "integer", "bigint")
    decimal = ints + ("numeric",)
    numbers = decimal + ("real", "double precision")
    types = numbers + ("money",)
    accepted = (ints, ints, ints, decimal, numbers, numbers, ("money",))
    for target, sources in zip(types, accepted):
        query(f"CREATE TABLE {parent}(k {target} PRIMARY KEY)")
        for source in types:
            ddl = f"CREATE TABLE {child}(v {source} REFERENCES {parent}(k))"
            if source in sources:
                query(ddl)
                query(f"INSERT INTO {parent} VALUES ('-1'),('2')")
                query(f"INSERT INTO {child} VALUES ('-1')")
                query(f"UPDATE {child} SET v='2'")
                query(f"UPDATE {child} SET v='3'", "23503")
                query(f"INSERT INTO {child} VALUES ('4')", "23503")
                query(f"DELETE FROM {parent} WHERE k='2'", "23503")
                assert query(f"SELECT count(*) FROM {child}") == [["1"]]
                query(f"DROP TABLE {child}")
                query(f"DELETE FROM {parent}")
            else:
                query(ddl, "42804")
                absent()
                query(f"CREATE TABLE {child}(v {source})")
                query(f"ALTER TABLE {child} ADD CONSTRAINT {child}_fk FOREIGN KEY(v) "
                      f"REFERENCES {parent}(k) NOT VALID", "42804")
                assert query(f"SELECT conname FROM pg_constraint WHERE conname='{child}_fk'") == []
                query(f"DROP TABLE {child}")
        query(f"DROP TABLE {parent}")

    # The entire definition must fail even if only the last field is incompatible.
    query(f"CREATE TABLE {parent}(a int2,b int8,PRIMARY KEY(a,b))")
    query("BEGIN", ready=b"T")
    query("SAVEPOINT guard_types", ready=b"T")
    query(f"CREATE TABLE {child}(x int8,y decimal(8,2),FOREIGN KEY(x,y) "
          f"REFERENCES {parent}(a,b))", "42804", b"E")
    query("ROLLBACK TO guard_types", ready=b"T")
    query(f"CREATE TABLE {child}(x int8,y int2,FOREIGN KEY(x,y) REFERENCES {parent}(a,b))", ready=b"T")
    query("COMMIT")
    query(f"INSERT INTO {parent} VALUES (-32768,32767)")
    query(f"INSERT INTO {child} VALUES(-32768,32767)")
    query(f"UPDATE {child} SET x=32768", "23503")
    assert query(f"SELECT x,y FROM {child}") == [["-32768", "32767"]]
    query(f"DROP TABLE {child}")
    query(f"DROP TABLE {parent}")


def main():
    test = Review('foreign_key_definition')
    token = uuid.uuid4().hex[:10]
    parent, child, missing = (name + token for name in ('parent_', 'child_', 'missing_'))

    def query(sql, expected=None, ready=b'I'):
        messages = test.client.simple_query(test.sock, sql)
        rows, state, error, _, _ = test.runner.decode_wire_result(messages)
        assert state == expected, (sql, state, error, expected)
        assert messages[-1] == (b'Z', ready), (sql, messages[-1])
        return rows

    def absent():
        assert query(f"SELECT oid FROM pg_class WHERE relname='{child}'") == []
        assert query(f"SELECT oid FROM pg_type WHERE typname IN ('{child}','_{child}')") == []

    def restart():
        if test.server:
            test.runner.restart_ours_after_crash(test.server, test.client)
            test.sock = test.server['sock']

    try:
        query(f'CREATE TABLE {parent}(i integer PRIMARY KEY, k integer, "K 2" integer UNIQUE, UNIQUE(i,k))')
        query(f'INSERT INTO {parent} VALUES (1,1,31),(2,3,32),(4,4,33)')
        cases = [
            (f'j integer REFERENCES {parent}(i,k)', '42830'),
            (f'j integer REFERENCES {parent}(k)', '42830'),
            (f'j integer REFERENCES {missing}(i)', '42P01'),
            (f'j integer REFERENCES {parent}(missing)', '42703'),
            (f'j text REFERENCES {parent}(i)', '42804'),
            (f'j integer, FOREIGN KEY(j) REFERENCES {parent}(i,k)', '42830'),
            (f'j integer, k integer, CONSTRAINT c FOREIGN KEY(j,k) REFERENCES {parent}(i)', '42830'),
            (f'j integer, k integer, FOREIGN KEY(j,k) REFERENCES {parent}(i,i)', '42830'),
        ]
        for definition, state in cases:
            query('BEGIN', ready=b'T')
            query('SAVEPOINT def_guard', ready=b'T')
            query(f'CREATE TABLE {child}({definition})', state, b'E')
            query('SELECT 1', '25P02', b'E')
            query('ROLLBACK TO def_guard', ready=b'T')
            query('COMMIT')
            absent()
        for columns in ('()', '(i,)', '(,i)', '(i k)'):
            query(f'CREATE TABLE {child}(j integer REFERENCES {parent}{columns})', '42601')
            absent()

        query(f'CREATE TABLE {child}(j integer REFERENCES {parent}, k integer REFERENCES {parent}("K 2"))')
        query(f'INSERT INTO {child} VALUES(1,31)')
        query(f'INSERT INTO {child} VALUES(1,90)', '23503')
        query(f'DROP TABLE {child}')
        query(f'CREATE TABLE {child}(j integer,k integer)')
        query(f'ALTER TABLE {child} ADD CONSTRAINT c FOREIGN KEY(j) REFERENCES {parent}(i,k)', '42830')
        query(f'ALTER TABLE {child} ADD CONSTRAINT c FOREIGN KEY(j,k) REFERENCES {parent}(i,k)')
        query(f'INSERT INTO {child} VALUES(2,3)')
        query(f'INSERT INTO {child} VALUES(2,2)', '23503')
        query(f'DROP TABLE {child}')

        # Two referencing positions may use one local value. The pair must
        # match a single row of the parent, including after a cold restart.
        query(f'CREATE TABLE {child}(j integer, FOREIGN KEY(j,j) REFERENCES {parent}(i,k))')
        query(f'INSERT INTO {child} VALUES(1)')
        query(f'INSERT INTO {child} VALUES(2)', '23503')
        restart()
        query(f'INSERT INTO {child} VALUES(4)')
        query(f'INSERT INTO {child} VALUES(2)', '23503')
        assert query(f'SELECT j FROM {child} ORDER BY j') == [['1'], ['4']]
        query(f'DROP TABLE {child}')
        # PostgreSQL allows the repeated source at definition time, but
        # rejects an action that assigns the same column twice. No partial
        # parent change or overwritten child value may escape this error.
        for action in ('CASCADE', 'SET NULL'):
            query(f'CREATE TABLE {child}(j integer, FOREIGN KEY(j,j) REFERENCES {parent}(i,k) '
                  f'ON UPDATE {action} ON DELETE {action})')
            query(f'INSERT INTO {child} VALUES (1),(4)')
            query(f'UPDATE {parent} SET i=7,k=8 WHERE i=1', '42601')
            assert query(f'SELECT i,k FROM {parent} ORDER BY i') == [['1', '1'], ['2', '3'], ['4', '4']]
            assert query(f'SELECT j FROM {child} ORDER BY j') == [['1'], ['4']]
            query('BEGIN', ready=b'T')
            if action == 'CASCADE':
                query(f'DELETE FROM {parent} WHERE i=4', ready=b'T')
                assert query(f'SELECT j FROM {child}', ready=b'T') == [['1']]
            else:
                query(f'DELETE FROM {parent} WHERE i=4', '42601', b'E')
            query('ROLLBACK')
            restart()
            assert query(f'SELECT j FROM {child} ORDER BY j') == [['1'], ['4']]
            query(f'DROP TABLE {child}')
        query(f'DROP TABLE {parent}')
        absent()
        numeric_keys(query, absent, parent, child)
        print('FOREIGN_KEY_DEFINITION_COMPLETE')
    finally:
        if not test.server:
            for sql in ('ROLLBACK', f'DROP TABLE IF EXISTS {child}', f'DROP TABLE IF EXISTS {parent}'):
                test.client.simple_query(test.sock, sql)
        test.close()


if __name__ == '__main__':
    main()
