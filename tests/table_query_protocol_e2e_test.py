#!/usr/bin/env python3
"""Exercise TABLE query expressions with PostgreSQL wire assertions."""

import struct

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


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
    wire.query('SELECT id FROM stock_data.own_stock ORDER BY id', rows=[('1',), ('2',)],
               tag='SELECT 2', fields=[('id', 23)])
    wire.command('CREATE TABLE public."Stock" (id int, qty bigint, note varchar(8))', 'CREATE TABLE')
    wire.command('INSERT INTO public."Stock" VALUES (9,99,NULL)', 'INSERT 0 1')
    wire.command('SET search_path TO public, stock_data', 'SET')
    table('TABLE "Stock"', [('9', '99', None)])
    table('TABLE stock_data.stock_view ORDER BY id', [first, second])


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        check_table_queries(Wire(client, server['sock']))
    finally:
        runner.stop_ours(server)
    print('[TABLE QUERY PROTOCOL] passed')


if __name__ == '__main__':
    main()
