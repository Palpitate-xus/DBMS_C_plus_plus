#!/usr/bin/env python3
"""Exercise TABLE query expressions with PostgreSQL wire assertions."""

import json
import struct

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def check_binary_row(wire, sql, columns, values):
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b'S'))
    assert [kind for kind, _ in frames] == [b'1', b'2', b'T', b'D', b'C', b'Z'], (sql, frames)
    assert wire.client.row_description_fields(frames) == columns, (sql, frames)
    assert wire.client.data_row_values(frames) == [values], (sql, frames)
    assert frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')], (sql, frames)


def check_table_expressions(wire):
    wire.command('CREATE TABLE table_inputs (n bigint)', 'CREATE TABLE')
    wire.command('CREATE TABLE empty_table_inputs (n bigint)', 'CREATE TABLE')
    wire.command('INSERT INTO table_inputs VALUES (9007199254740993), (NULL)', 'INSERT 0 2')

    for expression, expected in (
        ('EXISTS (TABLE table_inputs)', 't'),
        ('EXISTS ((TABLE table_inputs))', 't'),
        ('EXISTS (TABLE table_inputs OFFSET 1)', 't'),
        ('EXISTS (TABLE table_inputs LIMIT 0)', 'f'),
        ('NOT EXISTS (TABLE empty_table_inputs)', 't'),
        ('9007199254740993 IN (TABLE table_inputs)', 't'),
        ('7 IN (TABLE table_inputs)', None),
        ('7 NOT IN (TABLE table_inputs)', None),
        ('NULL::bigint IN (TABLE empty_table_inputs)', 'f'),
        ('9007199254740993 = ANY (TABLE table_inputs)', 't'),
        ('7 < ALL (TABLE table_inputs)', None),
        ('7 < ALL (TABLE empty_table_inputs)', 't'),
    ):
        wire.query(f'SELECT {expression} AS result', rows=[(expected,)], fields=[('result', 16)])

    wire.query('SELECT (TABLE table_inputs ORDER BY n NULLS LAST LIMIT 1) AS result',
               rows=[('9007199254740993',)], fields=[('result', 20)])
    wire.query('SELECT (TABLE empty_table_inputs) AS result', rows=[(None,)], fields=[('result', 20)])
    wire.query('SELECT (TABLE table_inputs) AS result', tag=None, state='21000')
    wire.query('SELECT ARRAY(TABLE table_inputs ORDER BY n NULLS LAST) AS result',
               rows=[('{9007199254740993,NULL}',)], fields=[('result', 1016)])
    wire.query('SELECT ARRAY(TABLE empty_table_inputs) AS result', rows=[('{}',)], fields=[('result', 1016)])

    scalar = '(TABLE table_inputs ORDER BY n NULLS LAST LIMIT 1)'
    bigint_cell = struct.pack('!q', 9007199254740993)
    value_column = (b'value', 0, 0, 20, 8, -1, 1)
    check_binary_row(wire, f'SELECT EXISTS ((TABLE table_inputs)) AS present, {scalar} AS value',
                     [(b'present', 0, 0, 16, 1, -1, 1), value_column], [b'\x01', bigint_cell])
    for sql in (
        f'SELECT {scalar} AS value FROM table_inputs LIMIT 1',
        f'SELECT q.value FROM (SELECT {scalar} AS value) q',
    ):
        check_binary_row(wire, sql, [value_column], [bigint_cell])
    check_binary_row(wire, f'VALUES ({scalar})', [(b'column1', 0, 0, 20, 8, -1, 1)], [bigint_cell])


def check_row_subqueries(wire):
    wire.command('CREATE TABLE pairs (a bigint, b int)', 'CREATE TABLE')
    wire.command('INSERT INTO pairs VALUES (1,2), (2,NULL), (3,4), (9007199254740993,8)', 'INSERT 0 4')
    for expression, expected in (
        ('(1,2) IN (TABLE pairs)', 't'),
        ('(1,2) IN ((TABLE pairs))', 't'),
        ('(1,2) IN ((TABLE pairs) ORDER BY a, b LIMIT 1)', 't'),
        ('(1,2) IN (SELECT a,b FROM pairs)', 't'),
        ('(1,2) IN (VALUES (1,2),(2,NULL))', 't'),
        ('(1,2) IN (WITH source AS (TABLE pairs) TABLE source)', 't'),
        ('(9,3) IN (TABLE pairs)', 'f'),
        ('(2,7) IN (TABLE pairs)', None),
        ('(2,7) NOT IN (TABLE pairs)', None),
        ('(2,7) NOT IN (TABLE pairs LIMIT 0)', 't'),
        ('(1,2) NOT IN (TABLE pairs)', 'f'),
        ('(9,3) NOT IN (TABLE pairs)', 't'),
        ('(1,2) = ANY (TABLE pairs)', 't'),
        ('(1,2) <> ALL (TABLE pairs)', 'f'),
        ('(1,2) < ALL (TABLE pairs ORDER BY a DESC LIMIT 1)', 't'),
        ('(2,7) < ANY (SELECT a,b FROM pairs WHERE a=2)', None),
        ('(NULL::int,2) IN (TABLE pairs)', None),
        ("('2',NULL) IN (TABLE pairs)", None),
        ('(9007199254740993,8) IN (TABLE pairs)', 't'),
        ('(9007199254740992,8) IN (TABLE pairs)', 'f'),
        ('ROW(1) IN (SELECT 1)', 't'),
        ("('ready','') IN (SELECT 'ready','')", 't'),
        ("('ready','') IN (VALUES ('ready',''), ('ready',NULL))", 't'),
        ('2 IN ((SELECT 1), 2)', 't'),
        ('(1,2) IN ((1,2), (2,NULL))', 't'),
    ):
        wire.query(f'SELECT {expression} AS result', rows=[(expected,)], fields=[('result', 16)])

    for expression, state in (
        ('ROW(1) IN (TABLE pairs)', '42601'),
        ('ROW(1,2,3) IN (TABLE pairs)', '42601'),
        ('ROW() IN (SELECT)', '0A000'),
        ("('bogus',2) IN (TABLE pairs)", '22P02'),
        ('(1,2) IN (TABLE missing_pairs)', '42P01'),
    ):
        wire.query(f'SELECT {expression} AS result', tag=None, state=state)

    wire.query('SELECT a FROM pairs p WHERE (p.a,p.b) IN '
               '(SELECT a,b FROM pairs q WHERE q.a=p.a) ORDER BY a',
               rows=[('1',), ('3',), ('9007199254740993',)], fields=[('a', 20)], tag='SELECT 3')
    check_binary_row(wire, 'SELECT (1,2) IN (TABLE pairs) AS found, '
                     '(2,7) NOT IN (TABLE pairs) AS uncertain',
                     [(b'found', 0, 0, 16, 1, -1, 1), (b'uncertain', 0, 0, 16, 1, -1, 1)],
                     [b'\x01', None])
    wire.command("CREATE TYPE pair_state AS ENUM ('ready','done')", 'CREATE TYPE')
    wire.command('CREATE TABLE state_pairs (state pair_state, note text)', 'CREATE TABLE')
    wire.command("INSERT INTO state_pairs VALUES ('ready',''), ('done',NULL)", 'INSERT 0 2')
    for expression, expected in (
        ("('ready','') IN (TABLE state_pairs)", 't'),
        ("('done','') IN (TABLE state_pairs)", None),
        ("('ready','') < ANY (TABLE state_pairs)", 't'),
    ):
        wire.query(f'SELECT {expression} AS result', rows=[(expected,)], fields=[('result', 16)])
    wire.query("SELECT ('invalid','') IN (TABLE state_pairs)", tag=None, state='22P02')


def check_single_row_comparisons(wire):
    for expression, expected in (
        ('(1,2) = (TABLE pairs ORDER BY a LIMIT 1)', 't'),
        ('(1,3) <> (TABLE pairs ORDER BY a LIMIT 1)', 't'),
        ('(1,2) != (TABLE pairs ORDER BY a LIMIT 1)', 'f'),
        ('(1,2) < (SELECT 1,3)', 't'),
        ('(1,2) > (SELECT 0,NULL::int)', 't'),
        ('(1,2) <= (VALUES (1,2))', 't'),
        ('(1,2) >= ((VALUES (1,2)))', 't'),
        ('(1,2) = (WITH source AS (SELECT 1,2) TABLE source)', 't'),
        ('(1,2) = (TABLE pairs LIMIT 0)', None),
        ('(NULL::int,6) = (SELECT NULL::int,7)', 'f'),
        ('(1,2) <> (SELECT 1::bigint,NULL::bigint)', None),
        ('(1,2) < (SELECT 1,NULL::int)', None),
        ('(9007199254740993,8) = (TABLE pairs ORDER BY a DESC LIMIT 1)', 't'),
        ('(9007199254740992,8) = (TABLE pairs ORDER BY a DESC LIMIT 1)', 'f'),
        ('ROW(1) = (VALUES (1))', 't'),
    ):
        wire.query(f'SELECT {expression} AS result', rows=[(expected,)], fields=[('result', 16)])

    for expression, state in (
        ('(1,2) = (TABLE pairs)', '21000'),
        ('(1,2) = (SELECT 1,2 UNION ALL SELECT 1,2)', '21000'),
        ('ROW(1) = (TABLE pairs LIMIT 0)', '42601'),
        ('ROW(1,2,3) = (TABLE pairs LIMIT 0)', '42601'),
        ('ROW() = (SELECT)', '0A000'),
        ('(1,2) = (TABLE missing_pairs)', '42P01'),
        ('(SELECT 1,2) = (1,2)', '42601'),
    ):
        wire.query(f'SELECT {expression} AS result', tag=None, state=state)

    wire.query('SELECT p.a, (p.a,p.b) = (SELECT q.a,q.b FROM pairs q '
               'WHERE q.a=p.a AND q.b IS NOT NULL) AS matched FROM pairs p ORDER BY p.a',
               rows=[('1','t'), ('2',None), ('3','t'), ('9007199254740993','t')],
               fields=[('a',20), ('matched',16)], tag='SELECT 4')
    check_binary_row(wire, 'SELECT (1,2) = (TABLE pairs ORDER BY a LIMIT 1) AS found, '
                     '(1,2) = (TABLE pairs LIMIT 0) AS missing',
                     [(b'found',0,0,16,1,-1,1), (b'missing',0,0,16,1,-1,1)], [b'\x01',None])
    wire.command('CREATE SEQUENCE comparison_calls', 'CREATE SEQUENCE')
    probe = "(nextval('comparison_calls'),2)"
    current = "SELECT currval('comparison_calls') AS value"
    wire.query(f'SELECT {probe} = (TABLE pairs LIMIT 0) AS result',
               rows=[(None,)], fields=[('result',16)])
    wire.query(current, rows=[('1',)], fields=[('value',20)])
    wire.query(f'SELECT {probe} = (TABLE pairs) AS result', tag=None, state='21000')
    wire.query(current, rows=[('2',)], fields=[('value',20)])
    wire.query(f'SELECT {probe} = (SELECT a,b FROM pairs WHERE a=p.a LIMIT 0) AS result '
               'FROM pairs p WHERE p.a=1', rows=[(None,)], fields=[('result',16)])
    wire.query(current, rows=[('2',)], fields=[('value',20)])


def check_parenthesized_subqueries(wire):
    for expression, result, oid in (
        ('(1,2) = ((SELECT 1,2) UNION SELECT 1,2)', 't', 16),
        ('(1,2) = ((SELECT 1,2) ORDER BY 1 LIMIT 1)', 't', 16),
        ('((SELECT 2) OFFSET 1)', None, 23),
        ('((SELECT 2) ORDER BY 1 LIMIT 1)', '2', 23),
        ('((SELECT 2 ORDER BY 1) FETCH FIRST ROW WITH TIES)', '2', 23),
        ('((SELECT 1) UNION SELECT 1)', '1', 23),
        ('(((SELECT 1) UNION ALL SELECT 2 ORDER BY 1 DESC LIMIT 1))', '2', 23),
        ('((VALUES (2),(1) ORDER BY 1 LIMIT 1) UNION ALL '
         '(VALUES (3),(4) ORDER BY 1 DESC LIMIT 1) ORDER BY 1 DESC FETCH FIRST ROW ONLY)', '4', 23),
        ('1 < ALL ((SELECT 2) UNION ALL SELECT 3)', 't', 16),
        ('1 < ALL ((((SELECT 2) UNION ALL SELECT 3)))', 't', 16),
        ('2 IN ((VALUES (1)) UNION ALL (VALUES (2)))', 't', 16),
        ('EXISTS ((SELECT 1 WHERE false) UNION ALL VALUES (1))', 't', 16),
        ('ARRAY((SELECT 2) UNION ALL SELECT 1 ORDER BY 1)', '{1,2}', 1007),
        ('((SELECT 1)+2)', '3', 23),
        ('2 IN ((SELECT 1), 2)', 't', 16),
        ('3 IN (((SELECT 1)+2))', 't', 16),
        ('3 IN ((((SELECT 1)+2)), (SELECT 8))', 't', 16),
        ('(ROW(1,2))=(1,2)', 't', 16),
        ("('((SELECT 1) UNION SELECT 2)')::text", '((SELECT 1) UNION SELECT 2)', 25),
    ):
        wire.query(f'SELECT {expression} AS result', rows=[(result,)], fields=[('result',oid)])
    for expression, state in (
        ('(1,2) = ((SELECT 1,2) UNION ALL SELECT 1,2)', '21000'),
        ('((SELECT 1) UNION ALL SELECT 2)', '21000'),
        ('((VALUES (1),(1)) ORDER BY 1 FETCH FIRST ROW WITH TIES)', '21000'),
        ('((SELECT 1) FETCH FIRST ROW WITH TIES)', '42601'),
        ('((SELECT 1) UNION ALL SELECT 2 FETCH FIRST ROW WITH TIES)', '42601'),
        ('EXISTS (((SELECT 1)+2))', '42601'),
    ):
        wire.query(f'SELECT {expression} AS result', tag=None, state=state)
    check_binary_row(wire, 'SELECT ((SELECT 2) ORDER BY 1 LIMIT 1) AS value, '
                     '(1,2) = ((SELECT 1,2) UNION SELECT 1,2) AS matched',
                     [(b'value',0,0,23,4,-1,1), (b'matched',0,0,16,1,-1,1)],
                     [struct.pack('!i', 2), b'\x01'])
    wire.query('SELECT p.a, ((SELECT q.b FROM pairs q WHERE q.a=p.a AND q.b IS NOT NULL) '
               'ORDER BY 1 LIMIT 1) AS value FROM pairs p ORDER BY p.a',
               rows=[('1','2'), ('2',None), ('3','4'), ('9007199254740993','8')],
               fields=[('a',20), ('value',23)], tag='SELECT 4')


def check_derived_set_queries(wire):
    high = 9007199254740993
    wire.command('CREATE TABLE derived_stock (a bigint, b integer)', 'CREATE TABLE')
    wire.command(f'INSERT INTO derived_stock VALUES ({high},7),(1,NULL),(1,NULL),(3,4)', 'INSERT 0 4')
    for query, rows in (
        ('(TABLE derived_stock) UNION ALL (VALUES (2,9))',
         [('1',None), ('1',None), ('2','9'), ('3','4'), (str(high),'7')]),
        ('TABLE derived_stock UNION VALUES (1,NULL::integer)',
         [('1',None), ('3','4'), (str(high),'7')]),
        ('(TABLE derived_stock) INTERSECT ALL (VALUES (1,NULL::integer),(1,NULL),(1,NULL))',
         [('1',None), ('1',None)]),
        ('(TABLE derived_stock) EXCEPT ALL (VALUES (1,NULL::integer))',
         [('1',None), ('3','4'), (str(high),'7')]),
    ):
        wire.query(f'SELECT q.a, q.b FROM ({query}) AS q ORDER BY q.a', rows=rows,
                   fields=[('a',20), ('b',23)], tag=f'SELECT {len(rows)}')

    wire.query('SELECT q.a FROM ((VALUES (3),(1)) UNION ALL (VALUES (8))) AS q(a) ORDER BY a',
               rows=[('1',), ('3',), ('8',)], fields=[('a',23)], tag='SELECT 3')
    wire.query('SELECT q.a FROM derived_stock p JOIN ((TABLE derived_stock) UNION ALL VALUES (2,9)) q '
               f'ON q.a=p.a WHERE p.a >= 3 ORDER BY q.a',
               rows=[('3',), (str(high),)], fields=[('a',20)], tag='SELECT 2')
    check_binary_row(wire, 'SELECT q.id,q.qty FROM ((TABLE derived_stock ORDER BY a DESC LIMIT 1) '
                     'UNION ALL (VALUES (2,9)) ORDER BY a DESC LIMIT 1) AS q(id,qty)',
                     [(b'id',0,0,20,8,-1,1), (b'qty',0,0,23,4,-1,1)],
                     [struct.pack('!q', high), struct.pack('!i', 7)])
    wire.query('SELECT q.a FROM ((TABLE derived_stock) UNION ALL (VALUES (2))) AS q', tag=None, state='42601')
    wire.query('SELECT q.a FROM ((TABLE derived_stock) UNION ALL VALUES (2,9) '
               'FETCH FIRST ROW WITH TIES) AS q', tag=None, state='42601')
    wire.command('CREATE SEQUENCE derived_calls', 'CREATE SEQUENCE')
    wire.query("SELECT q.n FROM ((SELECT 0::bigint AS n) UNION ALL "
               "(SELECT nextval('derived_calls'))) AS q LIMIT 1",
               rows=[('0',)], fields=[('n',20)])
    wire.query("SELECT currval('derived_calls')", tag=None, state='55000')


def check_derived_set_plan(wire):
    def find_node(plan, name):
        if plan['nodeType'] == name:
            return plan
        for child in plan['children']:
            match = find_node(child, name)
            if match is not None:
                return match
        return None

    for limit, count in (('', 5), (' LIMIT 1', 1)):
        sql = ('EXPLAIN (ANALYZE, FORMAT JSON) SELECT q.a '
               'FROM ((TABLE derived_stock) UNION ALL VALUES (2,9)) AS q' + limit)
        frames = wire.send_statements(sql)
        assert frames[-2:] == [(b'C', b'EXPLAIN\0'), (b'Z', b'I')], (sql, frames)
        plan = json.loads(wire.client.data_row_values(frames)[0][0])['plan']
        source = find_node(plan, 'Subquery Scan')
        assert source is not None and source['retainedInputRows'] == '0', (sql, plan)
        append = find_node(source, 'Append')
        assert append is not None and append['actualRows'] == count, (sql, plan)


def check_set_collations(wire):
    wire.command("CREATE COLLATION set_posix (provider=libc,locale='POSIX')", 'CREATE COLLATION')
    wire.command('CREATE TABLE set_labels (n text COLLATE "C", s text COLLATE "POSIX")', 'CREATE TABLE')
    wire.command("INSERT INTO set_labels VALUES ('A','z'),('z','A'),('A','A')", 'INSERT 0 3')
    for query, rows in (
        ('SELECT q.n FROM ((SELECT n COLLATE "C" FROM set_labels) UNION VALUES (\'omega\')) q ORDER BY n',
         [('A',), ('omega',), ('z',)]),
        ('SELECT n COLLATE "default" FROM set_labels UNION SELECT s FROM set_labels ORDER BY 1',
         [('A',), ('z',)]),
        ('SELECT n FROM set_labels UNION ALL SELECT s FROM set_labels',
         [('A',), ('z',), ('A',), ('z',), ('A',), ('A',)]),
        ('SELECT q.n FROM (VALUES (\'a\' COLLATE "POSIX"),(\'Z\')) q(n) UNION SELECT \'Z\' ORDER BY 1',
         [('Z',), ('a',)]),
        ('(SELECT \'a\' COLLATE "C" AS n UNION SELECT \'b\') UNION SELECT \'c\' COLLATE "POSIX" ORDER BY 1',
         [('a',), ('b',), ('c',)]),
        ('SELECT \'z\' COLLATE set_posix AS n UNION SELECT \'Z\' ORDER BY n FETCH FIRST ROW WITH TIES',
         [('Z',)]),
        ('SELECT NULL::text COLLATE "C" AS n INTERSECT ALL VALUES (NULL::text),(NULL::text)',
         [(None,)]),
    ):
        wire.query(query, rows=rows, fields=[('n',25)], tag=f'SELECT {len(rows)}')

    check_binary_row(wire, 'SELECT \'a\' COLLATE "C" AS label UNION SELECT \'a\' COLLATE pg_catalog."C"',
                     [(b'label',0,0,25,-1,-1,1)], [b'a'])
    wire.query('SELECT \'C \'::char(3) COLLATE "POSIX" AS n EXCEPT ALL SELECT \'C\'::char(4)',
               rows=[], fields=[('n',1042)], tag='SELECT 0')
    wire.query("SELECT '2'::text AS n UNION ALL VALUES ('10'),('2'),(NULL) "
               "ORDER BY n ASC NULLS LAST", rows=[('10',),('2',),('2',),(None,)],
               fields=[('n',25)], tag='SELECT 4')
    wire.query("SELECT NULL::text AS n UNION ALL VALUES ('10'),(NULL),('2') "
               "ORDER BY n DESC NULLS FIRST FETCH FIRST ROW WITH TIES",
               rows=[(None,),(None,)], fields=[('n',25)], tag='SELECT 2')
    wire.query("SELECT '10'::char(4) AS n UNION ALL VALUES ('2'::char(4)),('10 '::char(4)) "
               "ORDER BY n FETCH FIRST ROW WITH TIES",
               rows=[('10  ',),('10  ',)], fields=[('n',1042)], tag='SELECT 2')

    for query, state in (
        ('SELECT \'a\' COLLATE "C" UNION SELECT \'a\' COLLATE "POSIX" LIMIT 0', '42P21'),
        ('SELECT \'a\' COLLATE "C" UNION ALL SELECT \'a\' COLLATE "POSIX" LIMIT 0', '42P21'),
        ('SELECT \'a\' COLLATE "C" UNION SELECT \'a\' COLLATE public.set_posix', '42P21'),
        ('SELECT n FROM set_labels UNION SELECT s FROM set_labels LIMIT 0', '42P21'),
        ('SELECT n FROM set_labels UNION ALL SELECT s FROM set_labels ORDER BY 1', '42P22'),
        ('SELECT q.n FROM (SELECT n FROM set_labels UNION ALL SELECT s FROM set_labels) q ORDER BY n', '42P22'),
        ('SELECT q.n FROM (VALUES (\'a\' COLLATE "C"),(\'b\' COLLATE "POSIX")) q(n) UNION SELECT \'z\' LIMIT 0',
         '42P21'),
        ('SELECT \'a\' COLLATE missing_collation UNION SELECT \'b\' LIMIT 0', '42704'),
        ('SELECT 1 COLLATE "C" UNION SELECT 1 LIMIT 0', '42804'),
    ):
        wire.query(query, tag=None, state=state)


def check_table_queries(wire):
    wire.command('CREATE SCHEMA stock_data', 'CREATE SCHEMA')
    wire.command('CREATE TABLE stock_data."Stock" (id int, qty bigint, note varchar(8))', 'CREATE TABLE')
    wire.command('CREATE TABLE stock_data.history () INHERITS (stock_data."Stock")', 'CREATE TABLE')
    wire.command('INSERT INTO stock_data."Stock" VALUES (1,9007199254740993,\'\'),(2,NULL,NULL)', 'INSERT 0 2')
    wire.command("INSERT INTO stock_data.history VALUES (3,8,'child')", 'INSERT 0 1')
    wire.command('SET search_path TO stock_data, public', 'SET')

    columns = [('id', 23), ('qty', 20), ('note', 1043)]
    first, second, child = ('1', '9007199254740993', ''), ('2', None, None), ('3', '8', 'child')

    def table(sql, rows):
        wire.query(sql, rows=rows, fields=columns, tag=f'SELECT {len(rows)}')

    table('TABLE "Stock" ORDER BY id', [first, second, child])
    table('TABLE ONLY (stock_data."Stock") ORDER BY id DESC OFFSET 1 ROW FETCH FIRST ROW ONLY', [first])
    table('TABLE stock_data."Stock" * ORDER BY id DESC LIMIT 1', [child])
    table('TABLE "Stock" LIMIT 0', [])
    table('(TABLE ONLY "Stock") ORDER BY id DESC LIMIT 1', [second])
    table('TABLE ONLY "Stock" UNION ALL VALUES (9,34,\'other\') ORDER BY id',
          [first, second, ('9', '34', 'other')])
    table('SELECT * FROM ONLY "Stock" UNION ALL TABLE history ORDER BY id', [first, second, child])
    table('TABLE ONLY "Stock" INTERSECT TABLE "Stock" ORDER BY id', [first, second])
    table('WITH copied AS (TABLE ONLY "Stock") SELECT * FROM copied ORDER BY id', [first, second])
    table('WITH copied AS (SELECT * FROM ONLY "Stock") TABLE copied ORDER BY id', [first, second])
    wire.query('SELECT q.id FROM (TABLE ONLY "Stock" ORDER BY id DESC LIMIT 1) q',
               rows=[('2',)], fields=[('id', 23)])
    wire.command('CREATE TABLE stock_data.copied_stock (id int, qty bigint, note varchar(8))', 'CREATE TABLE')
    wire.command('INSERT INTO stock_data.copied_stock TABLE ONLY "Stock"', 'INSERT 0 2')
    table('TABLE stock_data.copied_stock ORDER BY id', [first, second])
    describe_scan = 'EXPLAIN (COSTS OFF) TABLE ONLY history'
    explain = wire.send_statements(describe_scan)
    plan = runner.decode_wire_result(explain, include_types=True)
    assert any('Seq Scan on history' in row[0] or 'TableScan(table=stock_data__history)' in row[0]
               for row in plan[0]), plan
    wire.check(describe_scan, explain, rows=plan[0], tag='EXPLAIN', fields=[('QUERY PLAN', 25)])

    for sql, state in (
        ('TABLE', '42601'), ('TABLE ORDER', '42601'), ('TABLE "Stock" AS x', '42601'),
        ('TABLE "Stock" WHERE id=1', '42601'), ('TABLE "Stock" ORDER id', '42601'),
        ('TABLE missing_stock LIMIT 0', '42P01'), ('TABLE "Stock" ORDER BY missing LIMIT 0', '42703'),
    ):
        wire.query(sql, tag=None, state=state)

    oid_reply = wire.send_statements('SELECT \'stock_data."Stock"\'::regclass::oid AS oid')
    relation_oid = int(wire.client.data_row_values(oid_reply)[0][0])
    sql = 'TABLE ONLY "Stock" ORDER BY id DESC LIMIT $1'
    name = b'stock_query'
    sync = wire.packet(b'S')
    parsed = wire.exchange(wire.parse(sql, name) + wire.packet(b'D', b'S' + name + b'\0') + sync)
    assert [kind for kind, _ in parsed] == [b'1', b't', b'T', b'Z'], parsed
    assert parsed[1] == (b't', struct.pack('!HI', 1, 20)) and parsed[-1] == (b'Z', b'I'), parsed

    def description(fmt):
        return [(b'id', relation_oid, 1, 23, 4, -1, fmt),
                (b'qty', relation_oid, 2, 20, 8, -1, fmt),
                (b'note', relation_oid, 3, 1043, -1, 12, fmt)]

    assert wire.client.row_description_fields(parsed) == description(0), parsed
    for count, binary_rows in ((1, [[struct.pack('!i', 2), None, None]]),
                               (2, [[struct.pack('!i', 2), None, None],
                                    [struct.pack('!i', 1), struct.pack('!q', 9007199254740993), b'']])):
        frames = wire.exchange(wire.bind(name, (str(count).encode(),), 1) + wire.describe_portal() +
                               wire.execute() + sync)
        assert [kind for kind, _ in frames] == [b'2', b'T'] + [b'D'] * count + [b'C', b'Z'], frames
        assert wire.client.row_description_fields(frames) == description(1), frames
        assert wire.client.data_row_values(frames) == binary_rows, frames
        assert frames[-2:] == [(b'C', f'SELECT {count}\0'.encode()), (b'Z', b'I')], frames

    wire.command('CREATE VIEW stock_data.stock_view AS TABLE ONLY "Stock"', 'CREATE VIEW')
    wire.command('CREATE MATERIALIZED VIEW stock_data.own_stock AS SELECT id FROM ONLY "Stock"', 'SELECT 2')
    wire.query('SELECT id FROM stock_data.own_stock ORDER BY id', rows=[('1',), ('2',)],
               tag='SELECT 2', fields=[('id', 23)])
    wire.command('REFRESH MATERIALIZED VIEW stock_data.own_stock', 'REFRESH MATERIALIZED VIEW')
    wire.query('TABLE stock_data.own_stock ORDER BY id', rows=[('1',), ('2',)],
               tag='SELECT 2', fields=[('id', 23)])
    wire.query('TABLE stock_data.own_stock ORDER BY id DESC LIMIT 1', rows=[('2',)], fields=[('id', 23)])
    view_reply = wire.send_statements("SELECT 'stock_data.own_stock'::regclass::oid AS oid")
    view_oid = int(wire.client.data_row_values(view_reply)[0][0])
    check_binary_row(wire, 'TABLE stock_data.own_stock ORDER BY id DESC LIMIT 1',
                     [(b'id', view_oid, 1, 23, 4, -1, 1)], [struct.pack('!i', 2)])
    wire.query('SELECT EXISTS (TABLE stock_data.own_stock) AS result',
               rows=[('t',)], fields=[('result', 16)])
    wire.query('TABLE stock_data.own_stock LIMIT 0', rows=[], tag='SELECT 0', fields=[('id', 23)])
    wire.command('REFRESH MATERIALIZED VIEW stock_data.own_stock WITH NO DATA', 'REFRESH MATERIALIZED VIEW')
    wire.query('TABLE stock_data.own_stock', tag=None, state='55000')
    wire.query('TABLE stock_data.own_stock LIMIT 0', tag=None, state='55000')
    for expression, state in (
        ('EXISTS (TABLE missing_stock)', '42P01'),
        ('1 IN (TABLE "Stock")', '42601'),
        ('(TABLE "Stock" LIMIT 1)', '42601'),
        ('ARRAY(TABLE "Stock")', '42601'),
    ):
        wire.query(f'SELECT {expression} AS result', tag=None, state=state)
    wire.command('REFRESH MATERIALIZED VIEW stock_data.own_stock', 'REFRESH MATERIALIZED VIEW')
    wire.query('TABLE stock_data.own_stock ORDER BY id', rows=[('1',), ('2',)],
               tag='SELECT 2', fields=[('id', 23)])
    wire.command('CREATE TABLE public."Stock" (id int, qty bigint, note varchar(8))', 'CREATE TABLE')
    wire.command('INSERT INTO public."Stock" VALUES (9,99,NULL)', 'INSERT 0 1')
    wire.command('SET search_path TO public, stock_data', 'SET')
    table('TABLE "Stock"', [('9', '99', None)])
    table('TABLE stock_data.stock_view ORDER BY id', [first, second])
    check_table_expressions(wire)
    check_row_subqueries(wire)
    check_single_row_comparisons(wire)
    check_parenthesized_subqueries(wire)
    check_derived_set_queries(wire)
    check_set_collations(wire)


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        wire = Wire(client, server['sock'])
        check_table_queries(wire)
        check_derived_set_plan(wire)
        wire.query("SELECT 'a' COLLATE nocase AS n UNION SELECT 'A'", tag='SELECT 1',
                   rows=[('a',)], fields=[('n',25)])
        wire.query("SELECT 'a' COLLATE nocase AS n UNION ALL SELECT 'A' ORDER BY n FETCH FIRST ROW WITH TIES",
                   tag='SELECT 2', rows=[('a',), ('A',)], fields=[('n',25)])
    finally:
        runner.stop_ours(server)
    print('[TABLE QUERY PROTOCOL] passed')


if __name__ == '__main__':
    main()
