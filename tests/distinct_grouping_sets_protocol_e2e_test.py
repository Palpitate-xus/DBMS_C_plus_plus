#!/usr/bin/env python3
"""Deduplicate grouping definitions, not their visible result rows."""
from collections import defaultdict
import json
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None if reference else runner.start_ours(client)
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        sock = server['sock']
    wire = Wire(client, sock)
    check = Checks(client)
    fields = [('a', 23), ('b', 23), ('mask', 23), ('n', 20), ('total', 20)]
    original = [(1, 10, 2), (1, 20, 3), (2, 10, 5), (None, None, 7)]
    checks = 0

    def predicted(sets):
        rows = []
        for keys in sets:
            counts = defaultdict(list)
            for a, b, qty in original:
                values = (a, b)
                counts[tuple(v if i in keys else None for i, v in enumerate(values))].append(qty)
            for (a, b), values in counts.items():
                mask = (0 if 0 in keys else 2) | (0 if 1 in keys else 1)
                rows.append((a, b, mask, len(values), sum(values)))
        return sorted(rows, key=lambda r: (r[2], r[0] is None, r[0], r[1] is None, r[1]))

    def grouped(grouping, sets, fmt=None, table='g_sales', ready=b'I'):
        rows = predicted(sets)
        check.query(wire, f'SELECT a,b,GROUPING(a,b) AS mask,count(*) AS n,sum(qty) AS total FROM {table} '
                    f'GROUP BY {grouping} ORDER BY mask,a NULLS LAST,b NULLS LAST', f'SELECT {len(rows)}',
                    rows, fields, fmt=fmt, ready=ready)

    def expected_state(statement, state):
        check.query(wire, statement, state=state)

    default = ((0, 1), (0,), (0,), (0, 1), (0,), ())
    unique = ((0, 1), (0,), ())
    try:
        check.query(wire, 'CREATE TABLE g_sales(a int,b int,qty int)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO g_sales VALUES(1,10,2),(1,20,3),(2,10,5),(NULL,NULL,7)', 'INSERT 0 4')
        check.query(wire, 'CREATE TABLE g_supply() INHERITS(g_sales)', 'CREATE TABLE')
        for mode in (None, 0, 1):
            grouped('ROLLUP(a),ROLLUP(a,b)', default, mode)
            grouped('ALL ROLLUP(a),ROLLUP(a,b)', default, mode)
            grouped('DISTINCT ROLLUP(a),ROLLUP(a,b)', unique, mode)
        grouped('DISTINCT GROUPING SETS(ROLLUP(a),GROUPING SETS((a),(),(b)))', ((0,), (1,), ()))
        grouped('DISTINCT CUBE((a,b)),GROUPING SETS((a,b),(b,a),())', ((0, 1), ()))
        grouped('ALL (a,b),GROUPING SETS((),(a))', ((0, 1), (0, 1)))
        grouped('DISTINCT GROUPING SETS((a),(b),())', ((0,), (1,), ()), table='ONLY g_sales')
        check.query(wire, 'SELECT a AS x,count(*) AS n FROM g_sales '
                    'GROUP BY DISTINCT GROUPING SETS(1,x,g_sales.a) ORDER BY x NULLS LAST', 'SELECT 3',
                    [(1,2),(2,1),(None,1)], [('x',23),('n',20)], fmt=1)
        check.query(wire, 'SELECT a+1 AS x,count(*) AS n FROM g_sales '
                    'GROUP BY DISTINCT GROUPING SETS((g_sales.a + 1),(a+1),1) ORDER BY x NULLS LAST', 'SELECT 3',
                    [(2,2),(3,1),(None,1)], [('x',23),('n',20)])
        check.query(wire, 'SELECT a,b,count(*) AS n FROM g_sales WHERE a IS NULL '
                    'GROUP BY DISTINCT GROUPING SETS((a),(b),()) ORDER BY n', 'SELECT 3',
                    [(None,None,1)]*3, [('a',23),('b',23),('n',20)])
        check.query(wire, 'SELECT count(*) AS n FROM g_sales WHERE false GROUP BY ALL GROUPING SETS((),())',
                    'SELECT 2', [(0,), (0,)], [('n',20)])
        check.query(wire, 'SELECT count(*) AS n FROM g_sales WHERE false GROUP BY DISTINCT GROUPING SETS((),())',
                    'SELECT 1', [(0,)], [('n',20)], fmt=1)

        check.query(wire, 'SELECT a,GROUPING(a) AS mask,count(*) AS n FROM g_sales GROUP BY DISTINCT ' +
                    ','.join(['ROLLUP(a)'] * 12) + ' ORDER BY mask,a NULLS LAST', 'SELECT 4',
                    [(1,0,2),(2,0,1),(None,0,1),(None,1,4)], [('a',23),('mask',23),('n',20)])
        expected_state('SELECT count(*) FROM g_sales GROUP BY DISTINCT ' + ','.join(['ROLLUP(a)'] * 13), '54001')
        expected_state('SELECT count(*) FROM g_sales GROUP BY DISTINCT GROUPING SETS((a),)', '42601')
        expected_state('SELECT b,count(*) FROM g_sales GROUP BY GROUPING SETS((),())', '42803')
        check.query(wire, 'CREATE TABLE g_key(id int PRIMARY KEY, label int)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO g_key VALUES(1,7),(2,9)', 'INSERT 0 2')
        expected_state('SELECT label,count(*) FROM g_key GROUP BY DISTINCT ROLLUP(id)', '42803')
        check.query(wire, 'SELECT label,count(*) AS n FROM g_key GROUP BY DISTINCT id,ROLLUP(id) ORDER BY label',
                    'SELECT 2', [(7,1),(9,1)], [('label',23),('n',20)], fmt=1)
        check.query(wire, 'WITH g AS (SELECT a,count(*) AS n FROM g_sales '
                    'GROUP BY DISTINCT ROLLUP(a),ROLLUP(a)) SELECT count(*) AS n FROM g',
                    'SELECT 1', [(4,)], [('n',20)])
        check.query(wire, 'CREATE VIEW g_totals AS SELECT a,count(*) AS n FROM g_sales '
                    'GROUP BY DISTINCT ROLLUP(a),ROLLUP(a)', 'CREATE VIEW')
        check.query(wire, 'SELECT a,n FROM g_totals ORDER BY n,a NULLS LAST', 'SELECT 4',
                    [(2,1),(None,1),(1,2),(None,4)], [('a',23),('n',20)])

        if not reference:
            for table in ('g_sales', 'ONLY g_sales'):
                packets = wire.send_statements('EXPLAIN (FORMAT JSON) SELECT a,b,count(*) FROM ' + table +
                                               ' GROUP BY DISTINCT ROLLUP(a),ROLLUP(a,b)')
                rows, state, message, _, tag = runner.decode_wire_result(packets)
                assert state is None and tag in ('EXPLAIN', 'SELECT 1') and len(rows) == 1, (state, message, tag)
                top = json.loads(rows[0][0]); counts = []
                def visit(node):
                    if isinstance(node, dict):
                        if 'groupingSets' in node:
                            counts.append(node['groupingSets'])
                        for value in node.values(): visit(value)
                    if isinstance(node, list):
                        for value in node: visit(value)
                visit(top)
                assert 3 in counts, (table, counts, top)
                checks += 1
            check.query(wire, 'BEGIN', 'BEGIN', ready=b'T')
            check.query(wire, 'INSERT INTO g_supply VALUES (100,100,100)', 'INSERT 0 1', ready=b'T')
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server['sock'])
            grouped('DISTINCT ROLLUP(a),ROLLUP(a,b)', unique, 1)

        print(f'{check.cases + checks} checks passed for grouping set multiplicity and recovery.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
