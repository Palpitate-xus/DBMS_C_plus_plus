#!/usr/bin/env python3
"""Exact integer values, bounded DISTINCT, and protocol-visible execution."""
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP, localcontext
from functools import reduce
import json
import operator
import os
from pathlib import Path
import socket
import sys
from time import monotonic, sleep

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


SOURCE = ' FROM ia_l l JOIN ia_r r ON l.ref=r.id '
MAIN = ('SELECT l.k,GROUPING(l.k) AS g,count(DISTINCT l.n) AS d,'
        'count(DISTINCT l.n) FILTER (WHERE l.flag) AS f,'
        'sum(l.n) AS s,sum(DISTINCT l.n) AS u,round(avg(l.n),4) AS a,'
        'round(avg(DISTINCT l.n ORDER BY l.n DESC),4) AS ad,'
        'bit_xor(DISTINCT l.n) AS x, min(l.n) AS lo,max(l.n) AS hi' +
        SOURCE + 'GROUP BY ALL GROUPING SETS ((l.k),(l.k),()) ORDER BY g,l.k NULLS LAST')
FIELDS = [('k', 23), ('g', 23), ('d', 20), ('f', 20), ('s', 1700), ('u', 1700),
          ('a', 1700), ('ad', 1700), ('x', 20), ('lo', 20), ('hi', 20)]
BIN = ('SELECT l.k,count(DISTINCT l.n) AS d, min(l.n) AS lo, max(l.n) AS hi,'
       'bit_xor(DISTINCT l.n) AS x' + SOURCE + 'GROUP BY l.k ORDER BY l.k NULLS LAST')
BIN_FIELDS = [('k', 23), ('d', 20), ('lo', 20), ('hi', 20), ('x', 20)]
MAX, MIN = 2**63-1, -(2**63)


def average(values):
    # PostgreSQL chooses the division's display scale before ROUND(...,4),
    # so a mean near INT64_MAX has already rounded to the nearest integer.
    def leading(value):
        digits = str(abs(value))
        weight = (len(digits)-1)//4
        return weight, int(digits[:len(digits)-weight*4])

    total = sum(values)
    left, a = leading(total)
    right, b = leading(len(values))
    scale = max(0,16-4*(left-right-int(a<=b)))
    with localcontext() as context:
        context.prec = 60
        divided = (Decimal(total) / len(values)).quantize(Decimal(10)**-scale, rounding=ROUND_HALF_UP)
        return divided.quantize(Decimal('.0001'), rounding=ROUND_HALF_UP)


def summary(data):
    values = [n for _, _, _, n, _ in data if n is not None]
    distinct = set(values)
    filtered = {n for _, _, _, n, flag in data if n is not None and flag}
    if not values:
        return (0, 0, *[None]*7)
    return (len(distinct), len(filtered), sum(values), sum(distinct), average(values), average(distinct),
            reduce(operator.xor, distinct), min(values), max(values))


def expected(data):
    groups = defaultdict(list)
    for row in data:
        groups[row[1]].append(row)
    rows = []
    for key in sorted(groups, key=lambda k: (k is None,k)):
        row = (key, 0, *summary(groups[key]))
        rows.extend((row,row))
    rows.append((None, 1, *summary(data)))
    return rows


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host,port),timeout=runner.wire_timeout())
        client.startup_reference(sock,user,database,password)
        runner.verify_reference_version(client,sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    wire = Wire(client,sock)
    check = Checks(client)

    def literal(value):
        if value is None: return 'NULL'
        if isinstance(value,bool): return 'TRUE' if value else 'FALSE'
        return str(value)

    def insert(rows, ready=b'I'):
        values = ','.join('(' + ','.join(map(literal,row)) + ')' for row in rows)
        check.query(wire,'INSERT INTO ia_l VALUES '+values, f'INSERT 0 {len(rows)}',ready=ready)

    def explain(sql, distinct_spill=False):
        rows,state,msg,_,_ = runner.decode_wire_result(wire.send_statements(
            'EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) ' + sql))
        assert state is None and len(rows)==1, (sql,state,msg)
        if not reference:
            def nodes(node):
                yield node
                for part in node.get('children',[]):
                    yield from nodes(part)
            actual = list(nodes(json.loads(rows[0][0])['plan']))
            states = [node for node in actual if node.get('integerDistinctSort')=='external merge']
            assert bool(states)==distinct_spill, (sql,actual)
            if distinct_spill:
                assert int(states[0]['integerDistinctSpoolRows'])>512, states
        check.cases += 1

    def tapes():
        folder = Path('/proc') / str(server['process'].pid) / 'fd'
        found = []
        for fd in folder.iterdir():
            try:
                if runner.is_query_scratch_target(server['dir'], (path := os.readlink(fd))):
                    found.append(path)
            except FileNotFoundError:
                pass
        return found

    def start_distinct_spill(current):
        # One group and no final ORDER BY. Only DISTINCT can open a tape.
        sql = ('SELECT count(DISTINCT (a.id::bigint*10000+b.id)) FROM ia_l a CROSS JOIN ia_l b '
               'WHERE a.k=0 AND b.k=0 GROUP BY ()')
        current.sendall(client.typed(b'Q',sql.encode()+b'\0'))
        deadline = monotonic()+min(15,runner.wire_timeout())
        while monotonic()<deadline:
            opened = tapes()
            if opened and all(path.endswith(' (deleted)') for path in opened):
                return
            assert server['process'].poll() is None
            sleep(.01)
        raise AssertionError('integer distinct query never opened a tape')

    try:
        check.query(wire, 'CREATE TABLE ia_l(id int,k int,ref int,n bigint,flag boolean)', 'CREATE TABLE')
        check.query(wire, 'CREATE TABLE ia_r(id int PRIMARY KEY)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO ia_r VALUES(1),(2)', 'INSERT 0 2')
        data = [(i, 0, 1+i%2, i-360, i%3!=0) for i in range(720)]
        data.extend((1000+i, 0, 1+i%2, i-360, i%5==0) for i in range(160))
        data.extend((2000+i, key, 1, number, flag) for i,(key,number,flag) in enumerate((
            (1,MAX,True),(1,MAX,False),(1,MAX-1,True),(2,MIN,True),(2,MIN,True),(2,MIN+1,True),
            (3,MAX,True),(3,MIN,True),(3,9007199254740993,True),(4,None,False),
            (8,2,True),(8,None,True),(8,4,False),(8,-3,True),(8,6,None),(None,None,True))))
        for start in range(0,len(data),128):
            insert(data[start:start+128])
        exact = expected(data)
        binary = [(r[0], r[2], r[9], r[10], r[8]) for r in exact[:-1:2]]
        for memory in ('16MB','64kB'):
            check.query(wire, f"SET work_mem='{memory}'", 'SET')
            check.query(wire, MAIN, f'SELECT {len(exact)}', exact, FIELDS)
            check.query(wire, MAIN, f'SELECT {len(exact)}', exact, FIELDS, fmt=0)
            check.query(wire, BIN, f'SELECT {len(binary)}', binary, BIN_FIELDS, fmt=1)
            explain(MAIN, distinct_spill=(memory=='64kB'))

        # A scalar child exercises an actual implicit aggregate, not the
        # explicit empty grouping set used by the surrounding query.
        bound = ('SELECT (SELECT sum(n) FROM ia_l WHERE k=1) AS s,'
                 '(SELECT round(avg(n),4) FROM ia_l WHERE k=2) AS a,'
                 '(SELECT count(DISTINCT n) FROM ia_l WHERE k=0) AS d')
        check.query(wire,bound,'SELECT 1',[(3*MAX-1,average([MIN,MIN,MIN+1]),720)],
                    [('s',1700),('a',1700),('d',20)])
        check.query(wire, 'SELECT count(*) AS n,count(DISTINCT l.n) AS d,sum(l.n) AS s' + SOURCE +
                    'WHERE false GROUP BY ()','SELECT 1',[(0,0,None)],[('n',20),('d',20),('s',1700)])
        check.query(wire, 'SELECT sum(l.n::int) AS s,round(avg(l.n::smallint),4) AS a,'
                    'bool_and(l.flag) AS b,bool_or(l.flag) AS e' + SOURCE +
                    'WHERE l.k=8 GROUP BY ()','SELECT 1',[(9,Decimal('2.2500'),'f','t')])

        check.query(wire, 'CREATE SEQUENCE ia_orders', 'CREATE SEQUENCE')
        check.query(wire, "SELECT sum(l.n ORDER BY nextval('ia_orders')) FILTER (WHERE l.flag) AS s" +
                    SOURCE + 'WHERE l.k=8 GROUP BY ()','SELECT 1',[(-1,)],[('s',1700)])
        check.query(wire, "SELECT currval('ia_orders') AS calls",'SELECT 1',[(3,)],[('calls',20)])
        check.query(wire, 'SELECT sum(l.n ORDER BY 1/(l.id-705)), count(DISTINCT l.n)' + SOURCE +
                    'WHERE l.k=0 GROUP BY ()',state='22012')

        if not reference:
            folder = Path('/proc') / str(server['process'].pid) / 'fd'
            if folder.is_dir():
                assert not tapes()
                with socket.create_connection(('127.0.0.1',server['port']),timeout=runner.wire_timeout()) as cancel:
                    pid, secret = client.startup(cancel,'alice','info')
                    check.query(Wire(client,cancel),"SET work_mem='64kB'",'SET')
                    start_distinct_spill(cancel)
                    client.send_cancel_request(server['port'],pid,secret)
                    frames = client.read_until_ready(cancel)
                    assert [client.diagnostic_fields(body)[b'C'] for kind,body in frames if kind==b'E']==[b'57014']
                    assert frames[-1]==(b'Z',b'I') and not tapes()
                    check.cases += 1
            check.query(wire,'BEGIN','BEGIN',ready=b'T')
            insert([(4000,0,1,MAX,True)],ready=b'T')
            bigger = expected(data+[(4000,0,1,MAX,True)])
            check.query(wire,MAIN,f'SELECT {len(bigger)}',bigger,FIELDS,ready=b'T')
            if folder.is_dir():
                start_distinct_spill(wire.sock)
            runner.restart_ours_after_crash(server,client)
            wire = Wire(client,server['sock'])
            check.query(wire,"SET work_mem='64kB'",'SET')
            check.query(wire,MAIN,f'SELECT {len(exact)}',exact,FIELDS,fmt=0)
            assert not list(Path(server['dir']).glob('.dbms-sort-*'))
        print(f'{check.cases} checks passed for exact and bounded integer aggregates.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__=='__main__':
    main()
