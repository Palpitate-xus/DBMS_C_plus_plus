"""Verify physical key ordinals, class selection, text and binary vector output."""
import struct
from pathlib import Path

from compat.numeric_type_review import Review
from pg_index_catalog_protocol_e2e_test import ALL_FIELDS, VECTORS, relation_oid
from session_setting_functions_protocol_e2e_test import Wire


def binary_vector(oid, text):
    # int2vector and oidvector are one-dimensional arrays with lower bound zero.
    elements = [int(part) for part in text.split()]
    width, element, fmt = (2, 21, '!ih') if oid == 22 else (4, 26, '!iI')
    return (struct.pack('!iiIii', 1, 0, element, len(elements), 0) +
            b''.join(struct.pack(fmt, width, value) for value in elements))


def vectors(wire, index, expected):
    sql = ('SELECT indkey,indcollation,indclass,indoption FROM pg_catalog.pg_index '
           f'WHERE indexrelid={index}')
    fields = [(name.encode(), 2610, i, oid, -1, -1) for i, (name, oid) in enumerate(VECTORS, 16)]
    frames = wire.send_statements(sql)
    wire.check(sql, frames, fields=VECTORS, rows=[expected])
    assert wire.client.row_description_fields(frames) == [(*field, 0) for field in fields], frames
    frames = wire.exchange(wire.parse(sql) + wire.packet(b'D', b'S\0') +
                           wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b'S'))
    assert b''.join(tag for tag, _ in frames) == b'1tT2TDCZ', (sql, frames)
    assert frames[1] == (b't', b'\0\0')
    for offset, fmt in [(2, 0), (4, 1)]:
        assert wire.client.row_description_fields([frames[offset]]) == [(*f, fmt) for f in fields], frames
    values = [binary_vector(oid, part) for (_, oid), part in zip(VECTORS, expected)]
    assert wire.client.data_row_values(frames) == [values], (sql, frames, values)
    assert frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')]


def check_ordering(wire, ids):
    checks = {
        'mixed_keys': ('1 2 3 4 5', '0 0 0 0', '1978 1978 1978 1978', '3 0 1 2',
                       '(a DESC, b, c DESC NULLS LAST, d NULLS FIRST) INCLUDE (label)', 'a'),
        'single_key': ('2', '0', '1978', '2', '(b NULLS FIRST)', 'b'),
        'lower_key': ('0', '100', '3126', '1', '(lower(label) DESC NULLS LAST)', 'lower(label)'),
        'upper_key': ('0', '100', '3126', '0', '(upper((code)::text))', 'upper((code)::text)'),
    }
    for name, (*values, body, first) in checks.items():
        oid = ids[name]
        vectors(wire, oid, tuple(values))
        wire.query(f'SELECT pg_get_indexdef({oid}) AS defn, pg_get_indexdef({oid},1,false) AS firstkey',
                   fields=[('defn', 25), ('firstkey', 25)],
                   rows=[(f'CREATE INDEX {name} ON public.sort_keys USING btree {body}', first)])
    for name, function, number, oid, typmod in [('lower_key', 870, 5, 25, -1), ('upper_key', 871, 6, 1043, 14)]:
        arg = (f'{{VAR :varno 1 :varattno {number} :vartype {oid} :vartypmod {typmod} :varcollid 100 '
               f':varnullingrels (b) :varlevelsup 0 :varreturningtype 0 :varnosyn 1 :varattnosyn {number} :location -1}}')
        if oid == 1043:
            arg = ('{RELABELTYPE :arg ' + arg + ' :resulttype 25 :resulttypmod -1 :resultcollid 100 '
                   ':relabelformat 2 :location -1}')
        node = (f'({{FUNCEXPR :funcid {function} :funcresulttype 25 :funcretset false :funcvariadic false '
                f':funcformat 0 :funccollid 100 :inputcollid 100 :args ({arg}) :location -1}})')
        wire.query(f'SELECT indexprs FROM pg_index WHERE indexrelid={ids[name]}',
                   fields=[('indexprs', 194)], rows=[(node,)])
        wire.query(f'SELECT attname,atttypid,atttypmod FROM pg_attribute WHERE attrelid={ids[name]} AND attnum=1',
                   fields=[('attname', 19), ('atttypid', 26), ('atttypmod', 23)],
                   rows=[(name.split('_')[0], '25', '-1')])


def check_subscripts(wire, ids):
    table = f" FROM pg_index WHERE indexrelid={ids['mixed_keys']}"
    scalar = ("SELECT indkey[0] AS a, indkey[4] AS b, indkey[5] AS c, indoption[2] AS d, "
              "indclass[1] AS e, indcollation[0] AS f" + table)
    for mode in (wire, Wire(wire.client, wire.sock, True)):
        mode.query(scalar, rows=[('1', '5', None, '1', '1978', '0')],
                   fields=[('a', 21), ('b', 21), ('c', 21), ('d', 21), ('e', 26), ('f', 26)])
        mode.query("SELECT indkey[0:1] AS a, indoption[:] AS b, indclass[3:6] AS c, "
                   "indkey[6:7] AS d, indoption[-1] AS e, indkey[NULL] AS f, indkey[0][1] AS g" + table,
                   fields=[('a', 1005), ('b', 1005), ('c', 1028), ('d', 1005), ('e', 21), ('f', 21), ('g', 21)],
                   rows=[('{1,2}', '{3,0,1,2}', '{1978}', '{}', None, None, None)])
        mode.query("WITH t AS (SELECT *" + table + ") SELECT indkey[1] AS a FROM t WHERE indoption[0]=3",
                   fields=[('a', 21)], rows=[('2',)])
        for name, normal, pretty in [('lower_key', 'lower(label)', 'lower(label)'),
                                     ('upper_key', 'upper((code)::text)', 'upper(code::text)')]:
            mode.query("SELECT pg_get_expr(indexprs,indrelid) AS a, pg_get_expr(indexprs,indrelid,true) AS b "
                       f"FROM pg_index WHERE indexrelid={ids[name]}",
                       fields=[('a', 25), ('b', 25)], rows=[(normal, pretty)])
    frames = wire.exchange(wire.parse(scalar) + wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b'S'))
    assert wire.client.data_row_values(frames) == [[struct.pack('!h', 1), struct.pack('!h', 5), None,
                                                   struct.pack('!h', 1), struct.pack('!I', 1978),
                                                   struct.pack('!I', 0)]], frames


def check_local_metadata(wire, server, ids, title):
    for key in ['label COLLATE "C"', 'label text_pattern_ops']:
        wire.query(f'CREATE INDEX rejected_key ON sort_keys ({key})', tag=None, state='0A000')
        wire.query("SELECT oid FROM pg_class WHERE relname='rejected_key'", fields=[('oid', 26)], tag='SELECT 0')
    home = Path(server['dir']) / 'info'
    path = home / 'sort_keys.idxnames'
    image = path.read_bytes()
    assert b'\tO1:3012\n' in image
    try:
        for invalid in (b'O1:300', b'O1:4012', b'O2:3012', b'O1:'):
            path.write_bytes(image.replace(b'O1:3012', invalid))
            wire.query(f"SELECT indoption FROM pg_index WHERE indexrelid={ids['mixed_keys']}",
                       tag=None, state='XX001')
    finally:
        path.write_bytes(image)
    path = home / 'book.idxnames'
    image = path.read_bytes()
    assert b'\tO1:3\n' in image
    try:
        path.write_bytes(image.replace(b'\tO1:3\n', b'\n'))
        vectors(wire, title, ('4 3', '100', '3126', '3'))
    finally:
        path.write_bytes(image)


def main():
    test = Review('PG_INDEX_VECTORS')
    wire = Wire(test.client, test.sock)
    cases = {
        'book_pkey': ('1', '0', '1978', '0'),
        'book_shop': ('3 1 4', '0 0', '1979 1978', '0 0'),
        'book_title': ('4 3', '100', '3126', '3'),
        'book_code': ('6', '100', '10037', '0'),
        'book_date': ('0', '0', '3128', '0'),
        'book_num': ('8', '0', '3125', '0'),
        'book_amt': ('9', '0', '10098', '0'),
    }
    try:
        wire.command("CREATE TABLE book(id integer PRIMARY KEY, dropme integer, shop smallint, "
                     "title text, t timestamp, code varchar(12), b boolean, num numeric, amount bigint)",
                     'CREATE TABLE')
        wire.command('ALTER TABLE book DROP COLUMN dropme', 'ALTER TABLE')
        for sql in ['CREATE UNIQUE INDEX book_shop ON book(shop,id) INCLUDE(title)',
                    'CREATE INDEX book_title ON book(title DESC) INCLUDE(shop)',
                    'CREATE INDEX book_code ON book USING hash(code)',
                    "CREATE INDEX book_date ON book(date_trunc('day',t))",
                    'CREATE INDEX book_num ON book(num)',
                    'CREATE INDEX book_amt ON book USING brin(amount)']:
            wire.command(sql, 'CREATE INDEX')
        ids = {name: relation_oid(wire, name) for name in cases}
        for name, index in ids.items():
            vectors(wire, index, cases[name])
        owner = relation_oid(wire, 'book')
        heap = wire.client.data_row_values(wire.send_statements(
            f"SELECT reltoastrelid FROM pg_class WHERE oid={owner}"))[0][0].decode()
        toast_index = relation_oid(wire, 'pg_toast.pg_toast_' + owner + '_index')
        vectors(wire, toast_index, ('1 2', '0 0', '1981 1978', '0 0'))
        wire.query(f'SELECT i.* FROM pg_index i WHERE indrelid={heap}', fields=ALL_FIELDS,
                   rows=[(toast_index, heap, '2', '2', 't', 'f', 't', 'f', 't', 'f', 't', 'f', 't',
                          't', 'f', '1 2', '0 0', '1981 1978', '0 0', None, None)])
        wire.query("SELECT c.relname, i.indkey, i.indoption FROM pg_index i JOIN pg_class c "
                   f"ON c.oid=i.indexrelid WHERE i.indrelid={owner} ORDER BY c.relname",
                   fields=[('relname', 19), VECTORS[0], VECTORS[3]],
                   rows=[(name, cases[name][0], cases[name][3]) for name in sorted(cases)], tag='SELECT 7')
        wire.command('BEGIN', 'BEGIN', b'T')
        wire.command('DROP INDEX book_title', 'DROP INDEX', b'T')
        wire.query(f"SELECT indkey FROM pg_index WHERE indexrelid={ids['book_title']}",
                   fields=[VECTORS[0]], tag='SELECT 0', ready=b'T')
        wire.command('ROLLBACK', 'ROLLBACK')
        wire.command("CREATE TABLE sort_keys(a integer,b integer,c integer,d integer,label text,code varchar(10))",
                     'CREATE TABLE')
        indexes = {'mixed_keys': '(a DESC,b,c DESC NULLS LAST,d ASC NULLS FIRST) INCLUDE(label)',
                   'single_key': '(b ASC NULLS FIRST)', 'lower_key': '(lower(label) DESC NULLS LAST)',
                   'upper_key': '(upper(code))'}
        for name, body in indexes.items():
            wire.command(f'CREATE INDEX {name} ON sort_keys {body}', 'CREATE INDEX')
        ordered = {name: relation_oid(wire, name) for name in indexes}
        check_ordering(wire, ordered)
        check_subscripts(wire, ordered)
        wire.command("INSERT INTO sort_keys VALUES (4,1,3,NULL,'Book','test')", 'INSERT 0 1')
        wire.command('REINDEX TABLE sort_keys', 'REINDEX')
        wire.command('ALTER TABLE sort_keys RENAME COLUMN b TO rank_no', 'ALTER TABLE')
        wire.query(f"SELECT pg_get_indexdef({ordered['single_key']}) AS defn", fields=[('defn', 25)],
                   rows=[('CREATE INDEX single_key ON public.sort_keys USING btree (rank_no NULLS FIRST)',)])
        wire.query(f"SELECT pg_get_indexdef({ordered['mixed_keys']}) AS defn", fields=[('defn', 25)],
                   rows=[('CREATE INDEX mixed_keys ON public.sort_keys USING btree '
                          '(a DESC, rank_no, c DESC NULLS LAST, d NULLS FIRST) INCLUDE (label)',)])
        wire.command('ALTER TABLE sort_keys RENAME COLUMN rank_no TO b', 'ALTER TABLE')
        if test.server:
            check_local_metadata(wire, test.server, ordered, ids['book_title'])
            wire.command('BEGIN', 'BEGIN', b'T')
            wire.command('UPDATE sort_keys SET b=9 WHERE a=4', 'UPDATE 1', b'T')
            test.runner.restart_ours_after_crash(test.server, test.client)
            test.sock = test.server['sock']
            wire = Wire(test.client, test.sock)
        for name, index in ids.items():
            vectors(wire, index, cases[name])
        check_ordering(wire, ordered)
        check_subscripts(wire, ordered)
        wire.query("SELECT b FROM sort_keys WHERE a=4", fields=[('b', 23)], rows=[('1',)])
        print('PG_INDEX_VECTORS_COMPLETE')
    finally:
        test.close()


if __name__ == '__main__':
    main()
