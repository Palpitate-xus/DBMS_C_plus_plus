"""pg_class equality must respect NAME input, duplicate names and DDL visibility."""
from compat.numeric_type_review import Review
from pg_foreign_key_catalog_protocol_e2e_test import relation_oid
from session_setting_functions_protocol_e2e_test import Wire


def names(wire, predicate, expected, ready=b'I'):
    sql = f'SELECT c.relname FROM pg_catalog.pg_class c WHERE {predicate} ORDER BY c.oid'
    frames = wire.send_statements(sql)
    wire.check(sql, frames, fields=[('relname', 19)], rows=[[s] for s in expected],
               tag=f'SELECT {len(expected)}', ready=ready)
    assert wire.client.row_description_fields(frames) == [(b'relname', 1259, 2, 19, 64, -1, 0)], frames


def comparisons(wire, prefix, suffix):
    # Explicit TEXT has its own operator. UNKNOWN becomes NAME, keeping
    # only whole characters up to NAMEDATALEN - 1 bytes.
    long_name = prefix + suffix
    names(wire, f"c.relname='{long_name}'", [prefix])
    names(wire, f"'{long_name}'=c.relname", [prefix])
    names(wire, f"c.relname='{long_name}'::text", [])
    names(wire, f"c.relname='{long_name}'::varchar", [])
    names(wire, f"c.relname='{long_name}'::name", [prefix])
    names(wire, f"c.relname::text='{long_name}'", [])
    names(wire, f"'{long_name}'=CAST(c.relname AS varchar)", [])
    names(wire, f"c.relname::text='{long_name}'::name", [prefix])
    names(wire, f"c.relname IN ('{long_name}'::text, 'no_match')", [prefix])
    names(wire, f"c.relname::text IN ('{long_name}'::text, 'no_match'::name)", [])
    names(wire, f"c.relname::varchar IN ('{long_name}'::text, 'no_match'::name)", [prefix])
    names(wire, f"c.relname::varchar IN ('{long_name}', NULL)", [])
    names(wire, f"c.relname::varchar(1)='{prefix[0]}' AND c.relnamespace=2200", [prefix])
    for op, answer in [('=', 't'), ('<>', 'f'), ('<', 'f'), ('>=', 't'),
                       ('IS DISTINCT FROM', 'f'), ('IS NOT DISTINCT FROM', 't')]:
        wire.query(f"SELECT '{prefix}'::name {op} '{long_name}'", rows=[[answer]])
    wire.query(f"SELECT '{prefix}'::name = '{long_name}'::text", rows=[['f']])

    name, value = f"'{prefix}'::name", f"'{long_name}'"
    for expression, answer in [
            (f"{name} IN ({value}::text)", 'f'),
            (f"{name} IN ({value}::text,'abc')", 't'),
            (f"{value} IN ('abc'::text,{name})", 'f'),
            (f"{name} NOT IN ({value},NULL)", 'f'),
            (f"{name} NOT IN ('abc',NULL)", None),
            (f"'{prefix}'::varchar IN ({value}::text, 'z'::name)", 't'),
            (f"'{prefix}'::varchar(130) NOT IN ('z'::name, {value}::varchar)", 'f'),
            (f"{value}::varchar IN ({name}, 'z'::text)", 'f'),
            (f"{value} IN ('z'::varchar, {name})", 't'),
            (f"{value} IN ('z'::text, {name})", 'f'),
            (f"{name} BETWEEN {value} AND {value}", 't'),
            (f"{name} BETWEEN SYMMETRIC {value} AND {value}", 't'),
            (f"{name} NOT BETWEEN {value} AND {value}", 'f')]:
        wire.query(f"SELECT {expression} AS v", rows=[[answer]], fields=[('v', 16)])
    wire.query(f"SELECT NULLIF({value},{name}) AS v", rows=[[None]], fields=[('v', 19)])
    wire.query(f"SELECT NULLIF({value}::varchar,{name}) AS v",
               rows=[[long_name]], fields=[('v', 25)])
    names(wire, f"c.relname IN ('{long_name}','does_not_exist')", [prefix])
    names(wire, f"c.relname BETWEEN '{long_name}' AND '{long_name}'", [prefix])
    names(wire, f"c.relname='{long_name}' AND NULLIF(c.relname,'{long_name}') IS NULL", [prefix])


def main():
    r = Review('class_name_lookup')
    try:
        wire = Wire(r.client, r.sock)
        inputs = [('q' * 63, 'more'), ('z' * 62, '界'), ('x' * 60 + '书', 'x')]
        for prefix, _ in inputs:
            wire.command(f'CREATE TABLE "{prefix}"(i integer)', 'CREATE TABLE')
        wire.command('CREATE TABLE "reader\'s"(i integer)', 'CREATE TABLE')
        for schema in ['catalog_east', 'catalog_west']:
            wire.command(f'CREATE SCHEMA {schema}', 'CREATE SCHEMA')
            wire.command(f'CREATE TABLE {schema}.catalog_book(i integer)', 'CREATE TABLE')
        east = relation_oid(wire, 'catalog_east.catalog_book')
        west = relation_oid(wire, 'catalog_west.catalog_book')
        assert east != west
        both = ['catalog_book'] * 2
        for extended in [False, True]:
            wire = Wire(r.client, r.sock, extended)
            for prefix, suffix in inputs:
                comparisons(wire, prefix, suffix)
            names(wire, "c.relname='reader''s'", ["reader's"])
            names(wire, "c.relname='catalog_book'", both)
            names(wire, "c.relname::text IN ('catalog_book','reader''s','catalog_book')",
                  ["reader's", *both])
            names(wire, "c.relname IN ('missing','catalog_book','catalog_book') AND c.oid=" + east,
                  ['catalog_book'])
            names(wire, "c.relname IN ('catalog_book',NULL)", both)
            names(wire, "c.relname IN ('catalog_book',lower('READER''S'))", ["reader's", *both])
            names(wire, "c.relname::text='reader''s' OR c.relname='catalog_book'", ["reader's", *both])
            names(wire, "c.relname='CATALOG_BOOK'", [])
            names(wire, "c.relname='catalog_book '", [])
            names(wire, "c.relname='catalog_book' AND c.oid=" + east, ['catalog_book'])
            names(wire, "c.relname='catalog_book' AND c.oid=1259", [])
            names(wire, "c.relname='catalog_book' OR c.oid=1259", ['pg_class', *both])
            names(wire, f"c.oid={west}", ['catalog_book'])
            wire.query("SELECT count(*) FROM (SELECT oid FROM pg_class WHERE relname='catalog_book') s",
                       rows=[['2']])
            wire.command('BEGIN', 'BEGIN', b'T')
            wire.command('ALTER TABLE catalog_west.catalog_book RENAME TO catalog_page', 'ALTER TABLE', b'T')
            names(wire, "c.relname='catalog_book'", ['catalog_book'], b'T')
            names(wire, "c.relname='catalog_page'", ['catalog_page'], b'T')
            wire.command('ROLLBACK', 'ROLLBACK')
            names(wire, "c.relname='catalog_book'", both)
            names(wire, "c.relname='catalog_page'", [])
            print('PASS', 'extended' if extended else 'simple')
        wire.command('DROP TABLE catalog_east.catalog_book', 'DROP TABLE')
        wire.command('CREATE TABLE catalog_east.catalog_book(n text)', 'CREATE TABLE')
        replacement = relation_oid(wire, 'catalog_east.catalog_book')
        assert replacement != east
        names(wire, f'c.oid={east}', [])
        names(wire, f'c.oid={replacement}', ['catalog_book'])
        if r.server:
            wire.command('BEGIN', 'BEGIN', b'T')
            wire.command('DROP TABLE catalog_west.catalog_book', 'DROP TABLE', b'T')
            names(wire, "c.relname='catalog_book'", ['catalog_book'], b'T')
            r.runner.restart_ours_after_crash(r.server, r.client)
            r.sock = r.server['sock']
            wire = Wire(r.client, r.sock)
            names(wire, "c.relname='catalog_book'", both)
            names(wire, f'c.oid={east}', [])
            names(wire, f'c.oid={replacement}', ['catalog_book'])
            names(wire, f'c.oid={west}', ['catalog_book'])
            print('PASS crash recovery')
        else:
            # The reference database outlives this client. Drop only the
            # objects created above so the same fixture can run again.
            for schema in ['catalog_east', 'catalog_west']:
                wire.command(f'DROP TABLE {schema}.catalog_book', 'DROP TABLE')
                wire.command(f'DROP SCHEMA {schema}', 'DROP SCHEMA')
            for table in [prefix for prefix, _ in inputs] + ["reader's"]:
                wire.command(f'DROP TABLE "{table}"', 'DROP TABLE')
    finally:
        r.close()


if __name__ == '__main__':
    main()
