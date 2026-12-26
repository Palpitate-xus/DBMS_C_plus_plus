"""Keep all columns of REFERENCES and propagate the definition SQLSTATE."""
import uuid

from compat.numeric_type_review import Review
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from session_setting_functions_protocol_e2e_test import Wire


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


def oid_input(w, child):
    sql = f"INSERT INTO {child}(v) VALUES($1)"
    for value, state in ((4294967295, None), (-1, "22003"), (4294967296, "22003"), (2, "23503")):
        frames = w.exchange(w.parse(sql, oids=(20,)) +
                            w.bind(arguments=(value.to_bytes(8, "big", signed=True),), input_formats=(1,)) +
                            w.execute() + w.packet(b"S"))
        w.check(sql, frames, state=state, tag=None if state else "INSERT 0 1")
    sql = f"COPY {child}(v) FROM STDIN"
    begin_copy(w.client, w.sock, sql, columns=1)
    w.sock.sendall(w.packet(b"d", b"1\n-1\n") + w.packet(b"c"))
    w.check(sql, finish_simple_copy(w.client, w.sock), state="22003", tag=None)
    w.query(f"SELECT v FROM {child}", rows=[("4294967295",)], fields=[("v", 20)])


def oid_keys(test, query, restart, parent, child):
    # The parent's operator determines the direction of the implicit cast.
    query(f"CREATE TABLE {parent}(k integer PRIMARY KEY)")
    query(f"CREATE TABLE {child}(v oid REFERENCES {parent})", "42804")
    query(f"DROP TABLE {parent}")
    query(f"CREATE TABLE {parent}(k oid PRIMARY KEY)")
    query(f"INSERT INTO {parent} VALUES (0),(1),('2147483648'),('4294934528'),('4294967295')")
    for source in ("numeric", "real", "double precision", "money"):
        query(f"CREATE TABLE {child}(v {source} REFERENCES {parent})", "42804")
    for source, low, high in (("int2", -32768, -1), ("int4", -2147483648, -1),
                              ("int8", 2147483648, 4294967295)):
        query(f"CREATE TABLE {child}(v {source} REFERENCES {parent}(k) "
              "ON UPDATE CASCADE ON DELETE CASCADE)")
        query(f"INSERT INTO {child} VALUES ({low}),({high}),(NULL)")
        query(f"INSERT INTO {child} VALUES (2)", "23503")
        query(f"UPDATE {child} SET v=1 WHERE v={low}")
        query(f"UPDATE {child} SET v={low} WHERE v=1")
        if source == "int2":
            query(f"UPDATE {parent} SET k=3 WHERE k=1", "42804")
            query(f"UPDATE {parent} SET k=3 WHERE k='4294967295'", "42804")
        else:
            query(f"UPDATE {parent} SET k='4294967294' WHERE k='4294967295'")
            assert query(f"SELECT v FROM {child} WHERE v IS NOT NULL ORDER BY v") == [
                [str(low)], ["-2" if source == "int4" else "4294967294"]]
            query(f"UPDATE {parent} SET k='4294967295' WHERE k='4294967294'")
        query(f"DELETE FROM {parent} WHERE k='4294967295'")
        assert query(f"SELECT v FROM {child} WHERE v IS NOT NULL") == [[str(low)]]
        query(f"DROP TABLE {child}")
        query(f"INSERT INTO {parent} VALUES ('4294967295')")

    # Old, unvalidated values, transaction end and changes after queuing.
    query(f"CREATE TABLE {child}(v bigint)")
    query(f"INSERT INTO {child} VALUES (-1)")
    query(f"ALTER TABLE {child} ADD CONSTRAINT fk_oid FOREIGN KEY(v) REFERENCES {parent} "
          "DEFERRABLE INITIALLY IMMEDIATE NOT VALID")
    query(f"ALTER TABLE {child} VALIDATE CONSTRAINT fk_oid", "22003")
    query(f"DELETE FROM {parent} WHERE k=1", "22003")
    query(f"UPDATE {child} SET v=4294967295", "22003")
    query(f"UPDATE {child} SET v=v", "22003")
    query(f"DELETE FROM {child}")
    oid_input(Wire(test.client, test.sock), child)
    query(f"ALTER TABLE {child} VALIDATE CONSTRAINT fk_oid")
    restart()
    query(f"INSERT INTO {child} VALUES (1),(-1)", "22003")
    query(f"UPDATE {child} SET v=4294967296", "22003")
    query(f"DELETE FROM {parent} WHERE k='4294967295'", "23503")
    query("BEGIN", ready=b"T")
    query("SET CONSTRAINTS fk_oid DEFERRED", ready=b"T")
    query(f"UPDATE {child} SET v=-1", "22003", b"E")
    query("ROLLBACK")
    for finish in ("SET CONSTRAINTS fk_oid IMMEDIATE", "COMMIT", "repair"):
        query("BEGIN", ready=b"T")
        query("SET CONSTRAINTS fk_oid DEFERRED", ready=b"T")
        query(f"INSERT INTO {child} VALUES (-1)", ready=b"T")
        if finish == "repair":
            query(f"UPDATE {child} SET v=1 WHERE v=-1", ready=b"T")
            query("COMMIT")
        elif finish == "COMMIT":
            query(finish, "22003")
        else:
            query(finish, "22003", b"E")
            query("ROLLBACK")
        expected = [["4294967295"]]
        if finish == "repair":
            expected.insert(0, ["1"])
        assert query(f"SELECT v FROM {child} ORDER BY v") == expected
    query(f"DROP TABLE {child}")
    query(f"DROP TABLE {parent}")

    query(f"CREATE TABLE {parent}(k oid, g int, PRIMARY KEY(g,k))")
    query(f"INSERT INTO {parent} VALUES ('4294967295',1),('4294967294',2)")
    query(f"CREATE TABLE {child}(v int, g int)")
    query(f"INSERT INTO {child} VALUES (-1,1),(-2,2)")
    query(f"ALTER TABLE {child} ADD FOREIGN KEY(v,g) REFERENCES {parent}(k,g) "
          "ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED")
    query(f"INSERT INTO {child} VALUES (-1,2)", "23503")
    query(f"DELETE FROM {parent} WHERE g=1")
    assert query(f"SELECT v,g FROM {child} WHERE v IS NULL") == [[None, None]]
    query("BEGIN", ready=b"T")
    query(f"UPDATE {parent} SET k=1 WHERE g=2", ready=b"T")
    query("COMMIT", "23503")
    query(f"DROP TABLE {child}")
    query(f"DROP TABLE {parent}")

    # A NULL unique key must not act like oid zero in the heap fallback.
    query(f"CREATE TABLE {parent}(id int PRIMARY KEY, k oid UNIQUE)")
    query(f"INSERT INTO {parent} VALUES (1,NULL),(2,'4294967295'),(3,'4294967294')")
    query(f"CREATE TABLE {child}(v int REFERENCES {parent}(k) DEFERRABLE INITIALLY DEFERRED)")
    query(f"INSERT INTO {child} VALUES (0)", "23503")
    query(f"INSERT INTO {child} VALUES (-1),(-2)")
    query("BEGIN", ready=b"T")
    query(f"DELETE FROM {parent} WHERE id>1", ready=b"T")
    query("COMMIT", "23503")
    assert query(f"SELECT count(*) FROM {parent}") == [["3"]]
    query(f"DROP TABLE {child}")
    query(f"DROP TABLE {parent}")

    query(f"CREATE TABLE {parent}(k oid PRIMARY KEY, v int REFERENCES {parent} ON UPDATE CASCADE)")
    query(f"INSERT INTO {parent} VALUES ('4294967295',-1)")
    query(f"UPDATE {parent} SET k='4294967294'")
    assert query(f"SELECT k,v FROM {parent}") == [["4294967294", "-2"]]
    query(f"DROP TABLE {parent}")


def object_keys(query, restart, parent, child):
    # Object aliases share oid comparisons. Assignment to another alias
    # during a cascade is stricter than the initial comparison.
    for target in ("regclass", "regtype", "oid"):
        query(f"CREATE TABLE {parent}(k {target} PRIMARY KEY)")
        for local in ("regtype", "regclass", "oid", "integer", "smallint", "bigint"):
            query(f"CREATE TABLE {child}(v {local} CONSTRAINT obj_fk REFERENCES {parent}(k) "
                  "ON UPDATE CASCADE ON DELETE CASCADE)")
            query(f"INSERT INTO {parent} VALUES ('4294967295')")
            original = "-1" if local in ("integer", "smallint") else "4294967295"
            query(f"INSERT INTO {child} VALUES ('{original}')")
            query(f"INSERT INTO {child} VALUES ('0')", "23503")
            assert query("SELECT conpfeqop,conppeqop,conffeqop FROM pg_constraint "
                         "WHERE conname='obj_fk'") == [["{607}", "{607}", "{607}"]]
            if target == "regtype" and local == "integer":
                restart()
            incompatible = local == "smallint" or {target, local} == {"regclass", "regtype"}
            query(f"UPDATE {parent} SET k='4294967294'", "42804" if incompatible else None)
            expected = original if incompatible else "-2" if local == "integer" else "4294967294"
            assert query(f"SELECT v FROM {child}") == [[expected]]
            query(f"DELETE FROM {parent}")
            assert query(f"SELECT v FROM {child}") == []
            query(f"DROP TABLE {child}")
        query(f"DROP TABLE {parent}")

    # Resolve a real type name once. Both sides must compare by oid.
    query(f"CREATE TABLE {parent}(k regtype PRIMARY KEY)")
    query(f"INSERT INTO {parent} VALUES ('integer')")
    query(f"CREATE TABLE {child}(v oid REFERENCES {parent}(k) DEFERRABLE INITIALLY DEFERRED)")
    query(f"INSERT INTO {child} VALUES (23)")
    query(f"DELETE FROM {parent}", "23503")
    query(f"INSERT INTO {child} VALUES (20)", "23503")
    query(f"DROP TABLE {child}")
    query(f"DROP TABLE {parent}")
    query(f"CREATE TABLE {parent}(k char(10) PRIMARY KEY)")
    query(f"CREATE TABLE {child}(v name REFERENCES {parent})", "42804")
    query(f"CREATE TABLE {child}(v name)")
    query(f"ALTER TABLE {child} ADD FOREIGN KEY(v) REFERENCES {parent} NOT VALID", "42804")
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
        oid_keys(test, query, restart, parent, child)
        object_keys(query, restart, parent, child)
        print('FOREIGN_KEY_DEFINITION_COMPLETE')
    finally:
        if not test.server:
            for sql in ('ROLLBACK', f'DROP TABLE IF EXISTS {child}', f'DROP TABLE IF EXISTS {parent}'):
                test.client.simple_query(test.sock, sql)
        test.close()


if __name__ == '__main__':
    main()
