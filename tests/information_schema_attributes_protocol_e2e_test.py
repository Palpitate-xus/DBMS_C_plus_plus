"""Compare standalone composite fields, their protocol origin and DDL visibility."""
import struct

from compat.numeric_type_review import Review
from pg_foreign_key_catalog_protocol_e2e_test import relation_oid, value
from session_setting_functions_protocol_e2e_test import Wire

VIEW = 'information_schema.attributes'
NAMES = """udt_catalog udt_schema udt_name attribute_name ordinal_position attribute_default
is_nullable data_type character_maximum_length character_octet_length character_set_catalog
character_set_schema character_set_name collation_catalog collation_schema collation_name
numeric_precision numeric_precision_radix numeric_scale datetime_precision interval_type
interval_precision attribute_udt_catalog attribute_udt_schema attribute_udt_name scope_catalog
scope_schema scope_name maximum_cardinality dtd_identifier is_derived_reference_attribute""".split()
NUMBERS = {5, 9, 10, 17, 18, 19, 20, 22, 29}
VARYING = {6, 7, 8, 21, 31}
FIELDS = [(name, 23 if i in NUMBERS else 1043 if i in VARYING else 19)
          for i, name in enumerate(NAMES, 1)]
QUERY = (f"SELECT * FROM {VIEW} WHERE udt_name IN ('attr_shape','attr_shape','absent_shape') "
         "ORDER BY udt_schema, ordinal_position")


def field(db, schema, number, name, display, catalog_type, *, namespace='pg_catalog',
          nullable='YES', length=None, octets=None, precision=None, radix=None, scale=None,
          digits=None, interval=None, collation=None):
    return [db, schema, 'attr_shape', name, str(number), None, nullable, display,
            length, octets, None, None, None, db if collation else None,
            'pg_catalog' if collation else None, collation, precision, radix, scale,
            digits, interval, None, db, namespace, catalog_type, None, None, None, None,
            str(number), 'NO']


def check(w, oid, rows, ready=b'I'):
    frames = w.send_statements(QUERY)
    w.check(QUERY, frames, rows=rows, fields=FIELDS, tag=f'SELECT {len(rows)}', ready=ready)
    expected = [(name.encode(), oid, i, t, {19: 64, 23: 4, 1043: -1}[t],
                 7 if i in (7, 31) else -1, 0) for i, (name, t) in enumerate(FIELDS, 1)]
    actual = w.client.row_description_fields(frames)
    assert actual == expected, [(i, a, e) for i, (a, e) in enumerate(zip(actual, expected), 1) if a != e]


def binary(w, oid, rows):
    frames = w.exchange(w.parse(QUERY) + w.bind(result_format=1) +
                        w.describe_portal() + w.execute() + w.packet(b'S'))
    assert frames[-1] == (b'Z', b'I') and not any(k == b'E' for k, _ in frames), frames
    description = w.client.row_description_fields(frames)
    assert len(description) == 31
    for i, f in enumerate(description, 1):
        assert (f[1], f[2], f[3], f[-1]) == (oid, i, FIELDS[i-1][1], 1), f
    def encode(i, v):
        if v is None:
            return None
        return struct.pack('!i', int(v)) if i in NUMBERS else v.encode()
    expected = [[encode(i, v) for i, v in enumerate(row, 1)] for row in rows]
    assert w.client.data_row_values(frames) == expected, frames


def main():
    r = Review('information_schema_attributes')
    try:
        w = Wire(r.client, r.sock)
        db = value(w, 'SELECT current_database()')
        oid = int(relation_oid(w, VIEW))
        check(w, oid, [])
        w.command('CREATE TABLE attributes(i integer, extra text)', 'CREATE TABLE')
        w.command('INSERT INTO attributes(i) VALUES (42)', 'INSERT 0 1')
        w.command('ALTER TABLE attributes DROP COLUMN extra', 'ALTER TABLE')
        w.query('SELECT * FROM attributes', rows=[['42']], fields=[('i', 23)])
        for schema in ['attr_east', 'attr_west']:
            w.command(f'CREATE SCHEMA {schema}', 'CREATE SCHEMA')
        w.command('CREATE TABLE attr_shape(hidden integer)', 'CREATE TABLE')
        w.command('CREATE DOMAIN attr_east.attr_code AS varchar(7) NOT NULL', 'CREATE DOMAIN')
        for spec, state in [('integer COLLATE "C"', '42804'), ('text COLLATE c', '42704'),
                            ('text COLLATE public."C"', '42704'), ('text COLLATE absent_schema."C"', '3F000'),
                            ('text COLLATE', '42601'), ('text COLLATE "C" COLLATE "C"', '42601')]:
            w.query(f'CREATE TYPE attr_west.attr_shape AS (v {spec})', tag=None, state=state)
            check(w, oid, [])
        w.command('CREATE TYPE attr_west.attr_shape AS ("编号" bigint, label text COLLATE "C")', 'CREATE TYPE')
        w.command('CREATE TYPE attr_east.attr_shape AS (id integer, removed text, "Code" varchar(4) COLLATE pg_catalog."POSIX", '
                  'amount numeric(8,2), stamp timestamp(2), items integer[], code2 attr_east.attr_code, '
                  'detail attr_west.attr_shape, span interval day to second(2), flags bit(3))', 'CREATE TYPE')
        w.command('ALTER TYPE attr_east.attr_shape DROP ATTRIBUTE removed', 'ALTER TYPE')
        east, west = 'attr_east', 'attr_west'
        rows = [
            field(db, east, 1, 'id', 'integer', 'int4', precision='32', radix='2', scale='0'),
            field(db, east, 3, 'Code', 'character varying', 'varchar', length='4', octets='16', collation='POSIX'),
            field(db, east, 4, 'amount', 'numeric', 'numeric', precision='8', radix='10', scale='2'),
            field(db, east, 5, 'stamp', 'timestamp without time zone', 'timestamp', digits='2'),
            field(db, east, 6, 'items', 'ARRAY', '_int4'),
            field(db, east, 7, 'code2', 'USER-DEFINED', 'attr_code', namespace=east,
                  nullable='NO', length='7', octets='28'),
            field(db, east, 8, 'detail', 'USER-DEFINED', 'attr_shape', namespace=west),
            field(db, east, 9, 'span', 'interval', 'interval', digits='2', interval='DAY TO SECOND(2)'),
            field(db, east, 10, 'flags', 'bit', 'bit', length='3'),
            field(db, west, 1, '编号', 'bigint', 'int8', precision='64', radix='2', scale='0'),
            field(db, west, 2, 'label', 'text', 'text', octets='1073741824', collation='C'),
        ]
        for ext in [False, True]:
            w = Wire(r.client, r.sock, ext)
            check(w, oid, rows)
            w.query(f"SELECT count(*) FROM {VIEW} WHERE udt_name='attr_shape'", rows=[['11']])
            w.query(f"WITH x AS (SELECT * FROM {VIEW} WHERE udt_schema='attr_west') "
                    "SELECT attribute_name FROM x ORDER BY ordinal_position", rows=[['编号'], ['label']], tag='SELECT 2')
            w.command('SET search_path=information_schema,public', 'SET')
            w.query("SELECT a.attribute_name FROM attributes a JOIN pg_catalog.pg_namespace n "
                    "ON a.udt_schema=n.nspname WHERE n.nspname='attr_west' AND a.udt_name='attr_shape' "
                    "ORDER BY a.ordinal_position", rows=[['编号'], ['label']], tag='SELECT 2')
            if r.server:
                w.query('CREATE OR REPLACE VIEW attributes AS SELECT 1 AS x', tag=None, state='2BP01')
            w.command('SET search_path=public', 'SET')
            w.query('SELECT * FROM attributes', rows=[['42']], fields=[('i', 23)])
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('ALTER TYPE attr_east.attr_shape ADD ATTRIBUTE ok boolean', 'ALTER TYPE', b'T')
            check(w, oid, rows[:-2] + [field(db, east, 11, 'ok', 'boolean', 'bool')] + rows[-2:], b'T')
            w.command('ROLLBACK', 'ROLLBACK')
            check(w, oid, rows)
            print('PASS', 'extended' if ext else 'simple')
        binary(w, oid, rows)
        print('PASS binary')
        w.command('ALTER TYPE attr_east.attr_shape RENAME ATTRIBUTE id TO code_id', 'ALTER TYPE')
        rows[0][3] = 'code_id'
        check(w, oid, rows)
        if r.server:
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('ALTER TYPE attr_east.attr_shape DROP ATTRIBUTE flags', 'ALTER TYPE', b'T')
            check(w, oid, rows[:8] + rows[9:], b'T')
            r.runner.restart_ours_after_crash(r.server, r.client)
            r.sock = r.server['sock']
            w = Wire(r.client, r.sock, True)
            assert int(relation_oid(w, VIEW)) == oid
            check(w, oid, rows)
            print('PASS crash recovery')
            w.query(f'DROP VIEW {VIEW}', tag=None, state='2BP01')
            w.query(f'ALTER VIEW {VIEW} RENAME TO renamed', tag=None, state='42501')
            w.query(f'CREATE OR REPLACE VIEW {VIEW} AS SELECT 1 AS x', tag=None, state='2BP01')
            w.query('DROP SCHEMA information_schema CASCADE', tag=None, state='2BP01')
            check(w, oid, rows)
        w.command('DROP TYPE attr_east.attr_shape', 'DROP TYPE')
        check(w, oid, rows[-2:])
        w.command('DROP TYPE attr_west.attr_shape', 'DROP TYPE')
        check(w, oid, [])
        w.command('DROP DOMAIN attr_east.attr_code', 'DROP DOMAIN')
        w.command('DROP TABLE attr_shape', 'DROP TABLE')
        w.command('DROP TABLE attributes', 'DROP TABLE')
        for schema in [east, west]:
            w.command(f'DROP SCHEMA {schema}', 'DROP SCHEMA')
    finally:
        r.close()


if __name__ == '__main__':
    main()
