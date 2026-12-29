#!/usr/bin/env python3
"""Grouping on joined, derived and zero-column sources over both protocols."""
import json
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


JOIN = ' FROM cg_left l LEFT JOIN cg_right r ON l.k=r.k '
TOTALS = ('SELECT l.k,GROUPING(l.k) AS g,count(*) AS n,count(r.v) AS matched' + JOIN +
          'GROUP BY DISTINCT ROLLUP(l.k),ROLLUP(l.k) ORDER BY g,l.k NULLS LAST')
TOTAL_FIELDS = [('k', 23), ('g', 23), ('n', 20), ('matched', 20)]
TOTAL_ROWS = [(1, 0, 4, 4), (2, 0, 1, 0), (3, 0, 1, 0), (None, 0, 1, 0), (None, 1, 7, 4)]


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    wire = Wire(client, sock)
    check = Checks(client)
    try:
        for sql, tag in (
            ('CREATE TABLE cg_left(k int,v int)', 'CREATE TABLE'),
            ('CREATE TABLE cg_right(k int,v int)', 'CREATE TABLE'),
            ('INSERT INTO cg_left VALUES (1,10),(1,20),(2,30),(3,40),(NULL,50)', 'INSERT 0 5'),
            ('INSERT INTO cg_right VALUES (1,3),(1,5),(2,NULL),(9,7)', 'INSERT 0 4'),
        ):
            check.query(wire, sql, tag)

        for fmt in (None, 0, 1):
            check.query(wire, TOTALS, 'SELECT 5', TOTAL_ROWS, TOTAL_FIELDS, fmt=fmt)
            check.query(wire, TOTALS.replace('DISTINCT', 'ALL'), 'SELECT 13',
                        [r for row in TOTAL_ROWS[:4] for r in (row, row, row)] + TOTAL_ROWS[4:],
                        TOTAL_FIELDS, fmt=fmt)
            check.query(wire, 'SELECT 7 AS k,GROUPING(7) AS g,count(*) AS n '
                        'GROUP BY ROLLUP(1) ORDER BY g', 'SELECT 2', [(7,0,1),(None,1,1)],
                        [('k',23),('g',23),('n',20)], fmt=fmt)
            check.query(wire, 'SELECT count(*) AS n WHERE false GROUP BY ALL GROUPING SETS((),())',
                        'SELECT 2', [(0,), (0,)], [('n',20)], fmt=fmt)
        check.query(wire, 'SELECT count(*) AS n WHERE NULL GROUP BY DISTINCT GROUPING SETS((1+1),(),())',
                    'SELECT 1', [(0,)], [('n',20)])
        check.query(wire, 'SELECT count(1) AS n WHERE false GROUP BY (1+1)', 'SELECT 0', [], [('n',20)])
        check.query(wire, 'SELECT count(*) AS n GROUP BY ALL GROUPING SETS((),()) HAVING count(*)=1 '
                    'ORDER BY n OFFSET 1 LIMIT 1', 'SELECT 1', [(1,)], [('n',20)], fmt=1)
        check.query(wire, 'SELECT DISTINCT 1 AS n GROUP BY ALL GROUPING SETS((),())',
                    'SELECT 1', [(1,)], [('n',23)], fmt=1)
        check.query(wire, 'SELECT 2 AS a GROUP BY (+1)', 'SELECT 1', [(2,)], [('a',23)])
        check.query(wire, 'CREATE TABLE cg_child (extra int) INHERITS (cg_left)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO cg_child VALUES (2,60,1),(4,100,2)', 'INSERT 0 2')
        for fmt in (None, 0, 1):
            for misplaced in (
                'SELECT GROUPING(k) FROM cg_left',
                'SELECT 1 FROM cg_left WHERE GROUPING(k)=0 GROUP BY k',
                'SELECT GROUPING(k) AS g FROM cg_left GROUP BY g,k',
                'SELECT GROUPING(k) FROM cg_left GROUP BY 1,k',
                'SELECT 1 FROM cg_left LIMIT GROUPING(k)',
                'SELECT 1 FROM cg_left OFFSET GROUPING(k)',
                'SELECT 1 FROM cg_left l JOIN cg_right r ON GROUPING(l.k)=0',
            ):
                check.query(wire, misplaced, state='42803', fmt=fmt)
            check.query(wire, 'SELECT k,count(*) AS n FROM cg_left GROUP BY ROLLUP(k) '
                        'ORDER BY GROUPING(k)+1,sum(v) DESC,k', 'SELECT 6',
                        [(4,1),(2,2),(None,1),(3,1),(1,2),(None,7)], [('k',23),('n',20)], fmt=fmt)
            check.query(wire, 'SELECT k,count(*) AS n FROM cg_left GROUP BY k '
                        'ORDER BY count(*)-1 DESC,k LIMIT 3 OFFSET 1', 'SELECT 3',
                        [(2,2),(3,1),(4,1)], [('k',23),('n',20)], fmt=fmt)
        check.query(wire, 'DROP TABLE cg_child', 'DROP TABLE')

        for clause, state in (('true','42601'), ('NULL','42601'), ('(-1)','42P10'),
                              ('2','42P10'), ('count(*)','42803')):
            check.query(wire, 'SELECT 1 GROUP BY ' + clause, state=state)
        check.query(wire, 'SELECT l.k' + JOIN + 'GROUP BY DISTINCT ' + ','.join(['ROLLUP(l.k)']*13), state='54001')
        check.query(wire, 'SELECT 1 GROUP BY GROUPING SETS((),)', state='42601')
        check.query(wire, 'SELECT l.v,count(*)' + JOIN + 'GROUP BY l.k LIMIT 0', state='42803')
        check.query(wire, 'SELECT l.k,count(*)' + JOIN + 'GROUP BY k', state='42702')
        check.query(wire, 'SELECT l.k,GROUPING(r.k)' + JOIN + 'GROUP BY l.k', state='42803')
        check.query(wire, 'SELECT l.k GROUP BY l.k', state='42P01')
        check.query(wire, 'SELECT l.k AS k,count(*) FILTER(WHERE r.v>3) AS n,sum(r.v) AS s' + JOIN +
                    'WHERE l.k IS NOT NULL GROUP BY CUBE(l.k) '
                    'HAVING count(r.v)>0 ORDER BY GROUPING(l.k),l.k', 'SELECT 2',
                    [(1,2,16),(None,2,16)], [('k',23),('n',20),('s',20)], fmt=1)
        check.query(wire, 'SELECT k,GROUPING(k) AS g,count(*) AS n FROM cg_left FULL JOIN cg_right USING(k) '
                    'GROUP BY ROLLUP(k) ORDER BY g,k NULLS LAST', 'SELECT 6',
                    [(1,0,4),(2,0,1),(3,0,1),(9,0,1),(None,0,1),(None,1,8)], [('k',23),('g',23),('n',20)])
        check.query(wire, 'SELECT l.k,r.k AS other,count(*) AS n FROM cg_left l CROSS JOIN cg_right r '
                    'WHERE l.k=1 AND r.k=9 GROUP BY ALL (l.k,r.k),GROUPING SETS((),(r.k))',
                    'SELECT 2', [(1,9,2),(1,9,2)], [('k',23),('other',23),('n',20)], fmt=1)
        check.query(wire, 'SELECT a,a+1 AS b,coalesce(a+1,0) AS c,GROUPING(a,a+1) AS g,count(*) AS n '
                    'FROM (VALUES (1),(1),(NULL::int)) t(a) GROUP BY ROLLUP(a,b) ORDER BY g,a NULLS LAST',
                    'SELECT 5', [(1,2,2,0,2),(None,None,0,0,1),(1,None,0,1,2),
                                 (None,None,0,1,1),(None,None,0,3,3)],
                    [('a',23),('b',23),('c',23),('g',23),('n',20)], fmt=1)
        check.query(wire, 'SELECT a,(SELECT a) AS b FROM (VALUES (1),(2)) t(a) GROUP BY ROLLUP(a) '
                    'ORDER BY GROUPING(a),a', 'SELECT 3', [(1,1),(2,2),(None,None)], [('a',23),('b',23)])
        check.query(wire, 'SELECT a+1,(SELECT a) AS b FROM (VALUES (1),(2)) t(a) GROUP BY a+1', state='42803')
        for wrapped in (
            'SELECT count(*) AS n FROM (' + TOTALS + ') g',
            'WITH g AS (' + TOTALS + ') SELECT count(*) AS n FROM g',
            'SELECT count(*) AS n FROM (SELECT l.k FROM cg_left l GROUP BY DISTINCT ROLLUP(l.k),ROLLUP(l.k)) g',
        ):
            check.query(wire, wrapped, 'SELECT 1', [(5,)], [('n',20)], fmt=1)
        check.query(wire, 'CREATE TABLE cg_key(id int PRIMARY KEY,label int)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO cg_key VALUES(1,11),(2,22)', 'INSERT 0 2')
        check.query(wire, 'SELECT label,count(*) AS n FROM cg_key q JOIN cg_right r ON q.id=r.k '
                    'GROUP BY q.id,ROLLUP(q.id) ORDER BY label', 'SELECT 4',
                    [(11,2),(11,2),(22,1),(22,1)], [('label',23),('n',20)])
        check.query(wire, 'SELECT label,count(*) FROM cg_key q JOIN cg_right r ON q.id=r.k '
                    'GROUP BY ROLLUP(q.id)', state='42803')
        statement = ('SELECT l.k,count(*) AS n' + JOIN +
                     'WHERE l.k=$1 GROUP BY DISTINCT ROLLUP(l.k),ROLLUP(l.k) ORDER BY l.k NULLS LAST')
        wire.exchange(wire.parse(statement, b'cg_param', (23,)) + wire.packet(b'S'))
        for argument, expected in ((b'1', [(1,4),(None,4)]), (b'9', [(None,0)])):
            response = wire.exchange(wire.bind(b'cg_param', (argument,), result_format=1) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            assert [kind for kind, _ in response] == [b'2', b'T'] + [b'D']*len(expected) + [b'C', b'Z'], response
            assert client.data_row_values(response) == [
                [None if key is None else key.to_bytes(4, 'big', signed=True), count.to_bytes(8, 'big', signed=True)]
                for key, count in expected
            ], response
            check.cases += 1
        check.query(wire, 'CREATE SEQUENCE cg_seq', 'CREATE SEQUENCE')
        check.query(wire, "SELECT v,sum(nextval('cg_seq')) AS s,count(*) AS n FROM (VALUES(1),(2)) t(v) "
                    'GROUP BY GROUPING SETS((v),(),()) ORDER BY v NULLS LAST', 'SELECT 4',
                    [(1,1,1),(2,2,1),(None,3,2),(None,3,2)], [('v',23),('s',1700),('n',20)])
        check.query(wire, "SELECT currval('cg_seq') AS n", 'SELECT 1', [(2,)], [('n',20)])
        check.query(wire, 'CREATE ROLE cg_reader', 'CREATE ROLE')
        check.query(wire, 'GRANT SELECT (k) ON cg_left TO cg_reader', 'GRANT')
        check.query(wire, 'GRANT SELECT (k) ON cg_right TO cg_reader', 'GRANT')
        check.query(wire, 'SET ROLE cg_reader', 'SET')
        check.query(wire, 'SELECT l.k,count(*) FILTER (WHERE r.v>0)' + JOIN +
                    'GROUP BY l.k LIMIT 0', state='42501', fmt=1)
        check.query(wire, 'SELECT l.k,count(*) AS n' + JOIN +
                    'GROUP BY l.k ORDER BY l.k NULLS LAST', 'SELECT 4',
                    [(1,4),(2,1),(3,1),(None,1)], [('k',23),('n',20)], fmt=1)
        check.query(wire, 'RESET ROLE', 'RESET')
        if not reference:
            for sql, sets, result_rows in ((TOTALS,2,5), (TOTALS.replace('DISTINCT','ALL'),4,13),
                                           ('SELECT 1 GROUP BY ALL GROUPING SETS((),())',2,2)):
                rows, state, msg, _, _ = runner.decode_wire_result(
                    wire.send_statements('EXPLAIN (ANALYZE, FORMAT JSON) ' + sql))
                assert state is None and len(rows)==1, (sql, state, msg)
                graph = json.loads(rows[0][0])
                def nodes(node):
                    if isinstance(node, dict):
                        yield node
                        for value in node.values():
                            yield from nodes(value)
                    if isinstance(node, list):
                        for value in node:
                            yield from nodes(value)
                grouped = [n for n in nodes(graph) if n.get('nodeType') == 'TypedGroupAggregate']
                assert len(grouped)==1 and int(grouped[0]['groupingSets']) == sets, (sql, graph)
                assert grouped[0]['actualRows'] == result_rows, (sql, graph)
                check.cases += 1
            check.query(wire, 'BEGIN', 'BEGIN', ready=b'T')
            check.query(wire, 'INSERT INTO cg_right VALUES (1,8)', 'INSERT 0 1', ready=b'T')
            during = [(1,0,6,6), *TOTAL_ROWS[1:4], (None,1,9,6)]
            check.query(wire, TOTALS, 'SELECT 5', during, TOTAL_FIELDS, ready=b'T')
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server['sock'])
            check.query(wire, TOTALS, 'SELECT 5', TOTAL_ROWS, TOTAL_FIELDS, fmt=1)
        print(f'{check.cases} checks passed for grouping over joined, derived and no-FROM inputs.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
