#!/usr/bin/env python3
"""Check complete-key mutation probes and locked-row requalification."""

import importlib.util
import json
from pathlib import Path
import select
import socket
from struct import pack


def main():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        'composite_mutation_runner', root / 'tests/compat/pg_diff_runner.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    typed = client.typed
    first = server['sock']
    second = None
    table = 'wire_compound_mutation'
    prefix = 'shared-store-prefix-012345'

    def observe(frames, tag, rows=None, state=None, ready=b'I'):
        data, code, message, _, command = runner.decode_wire_result(frames)
        assert (code, command, frames[-1]) == (state, tag, (b'Z', ready)), (message, frames)
        if rows is not None:
            assert data == rows, (data, rows)
        return data

    def sql(connection, statement, tag, **expected):
        return observe(client.simple_query(connection, statement), tag, **expected)

    def stats(relation):
        frames = client.simple_query(first, 'SELECT * FROM pg_catalog.pg_stat_tables')
        rows, state, message, _, tag = runner.decode_wire_result(frames)
        assert (state, tag, frames[-1]) == (None, f'SELECT {len(rows)}', (b'Z', b'I')), message
        entry, = (row for row in rows if row[0] == relation)
        return [int(value) for value in entry[1:5]]

    def check_access(action, reads, relation=table, sequential_reads=None, probes=1):
        before = stats(relation)
        action()
        observed = [right - left for left, right in zip(before, stats(relation), strict=True)]
        heap = [0, 0] if sequential_reads is None else [1, sequential_reads]
        assert observed == [*heap, probes, reads], observed

    def where(order, shop=prefix):
        return f" WHERE shop='{shop}' AND ord={order}"

    def bind(name, shop, order):
        value = shop.encode()
        payload = (b'\0' + name + b'\0' + pack('!HHHI', 1, 1, 2, len(value)) +
                   value + pack('!iiHH', 4, order, 1, 1))
        first.sendall(typed(b'B', payload) + typed(b'D', b'P\0') +
                      typed(b'E', b'\0' + pack('!I', 0)) + typed(b'S'))
        return client.read_until_ready(first)

    def prepare(name, statement):
        first.sendall(typed(b'P', name + b'\0' + statement.encode() + b'\0' +
                            pack('!HII', 2, 25, 23)) + typed(b'S'))
        assert client.read_until_ready(first) == [(b'1', b''), (b'Z', b'I')]

    def overlap(statement, isolation='READ COMMITTED'):
        sql(second, 'BEGIN ISOLATION LEVEL ' + isolation, 'BEGIN', ready=b'T')
        second.sendall(typed(b'Q', statement.encode() + b'\0'))
        assert not select.select([second], [], [], 0.25)[0]

    def check_source_keys():
        orders = 'wire_source_key_orders'
        changes = 'wire_source_key_changes'
        sql(first, f'CREATE TABLE {orders}(shop text,id int,qty int,PRIMARY KEY(shop,id))', 'CREATE TABLE')
        sql(first, f'CREATE TABLE {changes}(n int PRIMARY KEY,shop text,id int,delta int)', 'CREATE TABLE')
        sql(first, f"INSERT INTO {changes} VALUES (1,'one',1,4),(2,'',2,5),(3,'one',1,6),(4,'absent',1,7)",
            'INSERT 0 4')
        bad_source = (f'DELETE FROM {orders} t USING (SELECT shop,100/(4-n) AS id FROM {changes}) s '
                      'WHERE t.shop=s.shop AND t.id=s.id RETURNING t.id')
        sql(first, bad_source, 'DELETE 0', rows=[])
        sql(first, f"INSERT INTO {orders} VALUES ('one',1,10),('',2,20),('keep',3,30)", 'INSERT 0 3')
        sql(first, bad_source, None, state='22012')
        sql(first, 'CREATE SEQUENCE wire_source_projections', 'CREATE SEQUENCE')
        cte = f'WITH s AS MATERIALIZED (SELECT * FROM {changes} ORDER BY n) '
        keys = 's.shop=t.shop AND t.id=s.id'
        update = (cte + f"UPDATE {orders} t SET qty=t.qty+s.delta+0*nextval('wire_source_projections') "
                  f'FROM s WHERE {keys} RETURNING t.id,t.qty,s.n')
        check_access(lambda: sql(first, update, 'UPDATE 2', rows=[['1','14','1'],['2','25','2']]),
                     2, orders, sequential_reads=1, probes=3)
        sql(first, "SELECT currval('wire_source_projections')", 'SELECT 1', rows=[['3']])
        # A later occurrence for the same key must still run its SET and report errors.
        sql(first, cte + f'UPDATE {orders} t SET qty=10/(s.n-3) FROM s WHERE {keys}',
            None, state='22012')
        sql(first, f'SELECT qty FROM {orders} ORDER BY id', 'SELECT 3', rows=[['14'],['25'],['30']])
        mixed = (cte + f"DELETE FROM {orders} t USING s WHERE t.shop='one' AND s.id=t.id "
                 "AND s.n=3 RETURNING t.id,s.delta")
        check_access(lambda: sql(first, mixed, 'DELETE 1', rows=[['1','6']]),
                     1, orders, sequential_reads=1, probes=2)
        # NULL AND another expression can demand that expression. If a
        # late source row is unusable, discard all earlier probe results.
        sql(first, f"INSERT INTO {changes} VALUES (5,NULL,2,0)", 'INSERT 0 1')
        sql(first, cte + f'DELETE FROM {orders} t USING s WHERE {keys} AND 10/s.delta>0',
            None, state='22012')
        sql(first, f'SELECT id FROM {orders} ORDER BY id', 'SELECT 2', rows=[['2'],['3']])
        sql(first, cte + f'DELETE FROM {orders} t USING s WHERE 10/s.delta>0 AND {keys}',
            None, state='22012')
        # The source may insert into the target as part of the same command.
        # Its inserted version only becomes a candidate in a later command.
        sql(first, f"WITH s AS (INSERT INTO {orders} VALUES ('new',77,11) RETURNING shop,id) "
            f'DELETE FROM {orders} t USING s WHERE {keys} RETURNING t.id', 'DELETE 0', rows=[])
        sql(first, f"SELECT qty FROM {orders} WHERE shop='new' AND id=77", 'SELECT 1', rows=[['11']])
        sql(first, f"WITH s AS (UPDATE {orders} SET shop='moved' WHERE shop='new' AND id=77 RETURNING shop,id) "
            f'DELETE FROM {orders} t USING s WHERE {keys} RETURNING t.id', 'DELETE 0', rows=[])
        sql(first, f"SELECT qty FROM {orders} WHERE shop='moved' AND id=77", 'SELECT 1', rows=[['11']])
        sql(first, f'DELETE FROM {changes} WHERE n=5', 'DELETE 1')
        for start in range(10, 550, 60):
            values = ','.join(f"({i},'absent',{i},1)" for i in range(start, start + 60))
            sql(first, f'INSERT INTO {changes} VALUES '+values, 'INSERT 0 60')
        sql(first, f"INSERT INTO {changes} VALUES (999,'keep',3,9)", 'INSERT 0 1')
        sql(first, "SET work_mem='64kB'", 'SET')
        large = cte + f'UPDATE {orders} t SET qty=s.delta FROM s WHERE {keys} RETURNING t.id,t.qty'
        def large_update():
            assert sorted(sql(first, large, 'UPDATE 2')) == [['2','5'],['3','9']]
        check_access(large_update, 0, orders, sequential_reads=1, probes=0)
        sql(first, "RESET work_mem", 'RESET')
        collated = (f"DELETE FROM {orders} t USING (SELECT 'KEEP'::text AS shop,3 AS id) s "
                    "WHERE t.shop=(s.shop COLLATE nocase) AND t.id=s.id RETURNING t.id")
        check_access(lambda: sql(first, collated, 'DELETE 1', rows=[['3']]), 0, orders, probes=0)

    try:
        sql(first, f'CREATE TABLE {table} (shop text, ord int, note text, PRIMARY KEY(shop,ord))',
            'CREATE TABLE')
        for start in range(0, 128, 32):
            values = ','.join(f"('shop-{i:06}',{i},'ordinary')" for i in range(start, start + 32))
            sql(first, f'INSERT INTO {table} VALUES ' + values, 'INSERT 0 32')
        sql(first, f"INSERT INTO {table} VALUES ('{prefix}',1,NULL),('{prefix}',2,'two'),"
            "('',4,'empty'),('O''Brien',5,'quoted'),('nullable',7,NULL)", 'INSERT 0 5')
        sql(first, f'REINDEX TABLE {table}', 'REINDEX')
        update = f'UPDATE {table}'
        delete = f'DELETE FROM {table}'
        check_access(lambda: sql(first, update+" SET note='changed'"+where(1)+' RETURNING note',
                                 'UPDATE 1', rows=[['changed']]), 1)
        check_access(lambda: sql(first, delete+where(3)+' RETURNING note', 'DELETE 0', rows=[]), 0)
        check_access(lambda: sql(first, update+" SET note='wrong'"+where(3, 'absent'),
                                 'UPDATE 0'), 0)
        check_access(lambda: sql(first, update+" SET note='quote kept'"+where(5, "O''Brien")+
                                 ' RETURNING note', 'UPDATE 1', rows=[['quote kept']]), 1)

        check_access(lambda: sql(first, update+" SET note='checked'"+where(5, "O''Brien")+
                                 " AND note='quote kept' RETURNING note", 'UPDATE 1', rows=[['checked']]), 1)
        check_access(lambda: sql(first, delete+where(5, "O''Brien")+" AND note='closed' RETURNING note",
                                 'DELETE 0', rows=[]), 1)
        check_access(lambda: sql(first, update+" SET note='checked' WHERE note='checked' "
                                 "AND shop='O''Brien' AND ord=5 RETURNING note",
                                 'UPDATE 1', rows=[['checked']]), 1)
        check_access(lambda: sql(first, delete+" WHERE note IS NULL AND shop='O''Brien' AND ord=5 RETURNING note",
                                 'DELETE 0', rows=[]), 1)
        check_access(lambda: sql(first, 'WITH seed AS (SELECT 1) '+update+
                                 " SET note='checked'"+where(5, "O''Brien")+
                                 ' AND note IS NOT NULL RETURNING note', 'UPDATE 1', rows=[['checked']]), 1)
        check_access(lambda: sql(first, delete+where(5, 'absent')+" AND 1/(ord-5)>0",
                                 'DELETE 0'), 0)
        sql(first, delete+where(5, "O''Brien")+" AND 1/(ord-5)>0", None, state='22012')
        before = stats(table)
        sql(first, delete+f" WHERE shop='{prefix}' AND 1/(ord-2)>0 AND ord=1", None, state='22012')
        assert stats(table)[2] == before[2]
        sql(first, update+" SET note='checked'"+where(5, "O''Brien")+
            " AND note='checked' OR shop='' AND ord=4", 'UPDATE 2')
        sql(first, update+" SET note='empty'"+where(4, ''), 'UPDATE 1')

        sql(first, "CREATE SEQUENCE composite_filter_calls", 'CREATE SEQUENCE')
        sql(first, "SELECT nextval('composite_filter_calls')", 'SELECT 1', rows=[['1']])
        effect = " AND nextval('composite_filter_calls')>0"
        check_access(lambda: sql(first, update+" SET note='checked'"+where(5, 'absent')+effect,
                                 'UPDATE 0'), 0)
        check_access(lambda: sql(first, update+" SET note='checked' WHERE note='checked' "
                                 "AND (shop='O''Brien' AND ord=5"+effect+")",
                                 'UPDATE 1'), 1)
        check_access(lambda: sql(first, delete+" WHERE note='open' AND shop='nullable' AND ord=7"+
                                 effect+' RETURNING note', 'DELETE 0', rows=[]), 1)
        sql(first, "SELECT currval('composite_filter_calls')", 'SELECT 1', rows=[['3']])

        sql(first, f"PREPARE point_update(text,int) AS {update} SET note='sql execute' "
            "WHERE $2=ord AND (note IS NOT NULL AND shop=$1) RETURNING note", "PREPARE")
        check_access(lambda: sql(first, "EXECUTE point_update('O''Brien',5)", "UPDATE 1",
                                 rows=[['sql execute']]), 1)
        sql(first, "EXECUTE point_update(NULL,5)", "UPDATE 0", rows=[])
        sql(first, f"INSERT INTO {table} VALUES ('NULL',6,'literal NULL')", "INSERT 0 1")
        check_access(lambda: sql(first, "EXECUTE point_update('NULL',6)", "UPDATE 1",
                                 rows=[['sql execute']]), 1)
        sql(first, f"PREPARE point_delete(int,text) AS {delete} "
            "WHERE ord=$1 AND $2=shop RETURNING note", "PREPARE")
        check_access(lambda: sql(first, "EXECUTE point_delete(6,'NULL')", "DELETE 1",
                                 rows=[['sql execute']]), 1)

        def explained_update():
            rows = sql(first, "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF, SUMMARY OFF) " +
                       update + " SET note='analyzed'" + where(5, "O''Brien") + " RETURNING note", "EXPLAIN")
            assert json.loads(rows[0][0])["actualRows"] == 1, rows

        check_access(explained_update, 1)
        sql(first, f"SELECT note FROM {table}" + where(5, "O''Brien"), "SELECT 1", rows=[['analyzed']])
        prepare(b'write_order', update+" SET note='binary' WHERE shop=$1 AND ord=$2 AND note='two' RETURNING note")
        prepare(b'remove_order', delete+" WHERE ord=$2 AND shop=$1 RETURNING note")
        check_access(lambda: observe(bind(b'write_order', prefix, 2), 'UPDATE 1', rows=[['binary']]), 1)
        check_access(lambda: observe(bind(b'remove_order', '', 4), 'DELETE 1', rows=[['empty']]), 1)
        prepare(b'joined_miss', delete+" AS t USING (SELECT 1 AS id) s "
                "WHERE t.shop=$1 AND t.ord=$2 AND s.id=t.ord RETURNING t.note")

        relation, = sql(first, f"SELECT oid FROM pg_catalog.pg_class WHERE relname='{table}'", 'SELECT 1')

        def binary_miss():
            frames = bind(b'joined_miss', "O'Brien", 999)
            assert [kind for kind, _ in frames] == [b'2', b'T', b'C', b'Z'], frames
            assert client.row_description_fields(frames) == [(b'note', int(relation[0]), 3, 25, -1, -1, 1)]
            observe(frames, 'DELETE 0', rows=[])

        check_access(binary_miss, 0, sequential_reads=1)

        second = socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout())
        client.startup(second, 'alice', 'info')
        sql(first, 'BEGIN', 'BEGIN', ready=b'T')
        sql(first, update+' SET ord=3'+where(1), 'UPDATE 1', ready=b'T')
        overlap(delete+where(1)+' RETURNING note')
        sql(first, 'COMMIT', 'COMMIT')
        observe(client.read_until_ready(second), 'DELETE 0', rows=[], ready=b'T')
        sql(second, 'COMMIT', 'COMMIT')
        sql(first, 'SELECT note FROM '+table+where(3), 'SELECT 1', rows=[['changed']])

        sql(first, 'BEGIN', 'BEGIN', ready=b'T')
        sql(first, update+" SET note='first'"+where(3), 'UPDATE 1', ready=b'T')
        overlap(update+" SET note=note || '-second'"+where(3)+' RETURNING note')
        sql(first, 'COMMIT', 'COMMIT')
        observe(client.read_until_ready(second), 'UPDATE 1', rows=[['first-second']], ready=b'T')
        sql(second, 'COMMIT', 'COMMIT')

        sql(first, 'BEGIN', 'BEGIN', ready=b'T')
        sql(first, update+" SET note='last'"+where(3), 'UPDATE 1', ready=b'T')
        overlap(delete+where(3), isolation='REPEATABLE READ')
        sql(first, 'COMMIT', 'COMMIT')
        observe(client.read_until_ready(second), None, state='40001', ready=b'E')
        sql(second, 'ROLLBACK', 'ROLLBACK')
        sql(first, 'SELECT note FROM '+table+where(3), 'SELECT 1', rows=[['last']])

        sql(first, 'BEGIN', 'BEGIN', ready=b'T')
        sql(first, update+" SET note='new status'"+where(3), 'UPDATE 1', ready=b'T')
        overlap(delete+where(3)+" AND note='last' RETURNING note")
        sql(first, 'COMMIT', 'COMMIT')
        observe(client.read_until_ready(second), 'DELETE 0', rows=[], ready=b'T')
        sql(second, 'COMMIT', 'COMMIT')
        sql(first, 'SELECT note FROM '+table+where(3), 'SELECT 1', rows=[['new status']])

        sql(first, 'CREATE TABLE wire_compound_separator ("Shop code" text, "Order no" text, '
            'note text, PRIMARY KEY("Shop code","Order no"))', 'CREATE TABLE')
        sql(first, "INSERT INTO wire_compound_separator VALUES "
            "('a','b' || chr(1) || 'c','first'),('a' || chr(1) || 'b','c','second')", 'INSERT 0 2')
        collision = '''DELETE FROM wire_compound_separator WHERE "Shop code"='a' ''' \
            '''AND "Order no"='b\x01c' AND note='first' RETURNING note'''
        check_access(lambda: sql(first, collision, 'DELETE 1', rows=[['first']]),
                     1, relation='wire_compound_separator')
        sql(first, 'SELECT note FROM wire_compound_separator', 'SELECT 1', rows=[['second']])
        check_source_keys()
    finally:
        if second is not None:
            second.close()
        runner.stop_ours(server)
    print('[COMPOSITE PRIMARY MUTATION] checked index probes, binary Bind and row-lock rechecks passed')


if __name__ == '__main__':
    main()
