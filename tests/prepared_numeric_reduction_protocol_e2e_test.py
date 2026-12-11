#!/usr/bin/env python3
"""Bound exact decimal aggregation after joins, including decimal DISTINCT."""
from decimal import Decimal, ROUND_HALF_UP, localcontext
import json
import os
from pathlib import Path
import socket
from struct import pack
import sys
from time import monotonic, sleep

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


SOURCE = ' FROM nr_l l JOIN nr_r r ON l.ref=r.id '
MAIN = ('SELECT l.k,GROUPING(l.k) AS g,count(DISTINCT l.id) AS ids,'
        'count(DISTINCT l.n) AS d,count(DISTINCT l.n) FILTER (WHERE l.on_sale) AS f,'
        'sum(l.n) AS s,round(avg(l.n),6) AS a,sum(DISTINCT l.n) AS ds,'
        'round(avg(DISTINCT l.n ORDER BY l.n DESC),6) AS da' + SOURCE +
        'WHERE l.k<4 GROUP BY ALL GROUPING SETS((l.k),(l.k),()) ORDER BY g,l.k')
FIELDS = [('k',23),('g',23),('ids',20),('d',20),('f',20),('s',1700),('a',1700),('ds',1700),('da',1700)]


def expected(data):
    def aggregates(rows):
        numbers = [Decimal(n) for _,_,_,n,_ in rows if n is not None]
        keys = set(numbers)
        filtered = {Decimal(n) for _,_,_,n,flag in rows if n is not None and flag}
        with localcontext() as ctx:
            ctx.prec = 48
            average = lambda values: (sum(values) / len(values)).quantize(Decimal('0.000001'), rounding=ROUND_HALF_UP)
            return (len({r[0] for r in rows}), len(keys), len(filtered),
                    sum(numbers) if numbers else None, average(numbers) if numbers else None,
                    sum(keys) if keys else None, average(keys) if keys else None)

    rows = []
    for key in sorted({row[1] for row in data}):
        row = (key, 0, *aggregates([item for item in data if item[1]==key]))
        rows.extend((row,row))
    rows.append((None, 1, *aggregates(data)))
    return rows


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None
    if reference:
        host,port,user,database,password = runner._reference_connection_settings()
        sock = socket.create_connection((host,port),timeout=runner.wire_timeout())
        client.startup_reference(sock,user,database,password)
        runner.verify_reference_version(client,sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    wire = Wire(client,sock)
    check = Checks(client)

    def insert(data, ready=b'I'):
        def numeric(value):
            return 'NULL' if value is None else "'" + value + "'::numeric"
        values = ','.join(f'({i},{k},{ref},{numeric(n)},{str(flag).upper()})' for i,k,ref,n,flag in data)
        check.query(wire,'INSERT INTO nr_l VALUES '+values,f'INSERT 0 {len(data)}',ready=ready)

    def plan(sql, *, spill, group_spill=False, mixed=None):
        frames = wire.send_statements('EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) '+sql)
        rows,state,message,_,_ = runner.decode_wire_result(frames)
        assert state is None and len(rows)==1,(sql,state,message)
        if not reference:
            def nodes(node):
                yield node
                for child in node.get('children',[]): yield from nodes(child)
            group, = (n for n in nodes(json.loads(rows[0][0])['plan']) if n['nodeType']=='TypedGroupAggregate')
            assert group['numericDistinctSort']==('external merge' if spill else 'memory'),group
            assert int(group['numericDistinctSpoolRows'])>300,group
            assert (group['groupMethod']=='hash batches')==group_spill,group
            if mixed is not None:
                assert (group.get('integerDistinctSort')=='external merge')==mixed,group
        check.cases += 1

    def tapes():
        files = Path('/proc') / str(server['process'].pid) / 'fd'
        if not files.is_dir(): return None
        paths = []
        for fd in files.iterdir():
            try:
                if runner.is_query_scratch_target(server['dir'], (target := os.readlink(fd))): paths.append(target)
            except FileNotFoundError:
                pass
        return paths

    def begin_tape(active):
        # No group partition, integer DISTINCT or final sort can open this tape.
        sql = ('SELECT count(DISTINCT (a.id*100000+b.id)::numeric) '
               'FROM nr_l a CROSS JOIN nr_l b WHERE a.k<3 AND b.k<3 GROUP BY ()')
        active.sendall(client.typed(b'Q',sql.encode()+b'\0'))
        timeout=monotonic()+min(18,runner.wire_timeout())
        while monotonic()<timeout:
            paths=tapes()
            if paths and all(path.endswith(' (deleted)') for path in paths): return
            assert server['process'].poll() is None
            sleep(.01)
        raise AssertionError('numeric DISTINCT did not open a tape')

    try:
        check.query(wire,"SELECT 0::numeric + '-0.01'::numeric AS a, '-0.01'::numeric + 0::numeric AS b",
                    'SELECT 1',[('-0.01','-0.01')],[('a',1700),('b',1700)])
        check.query(wire,'CREATE TABLE nr_l(id int,k int,ref int,n numeric,on_sale boolean)','CREATE TABLE')
        check.query(wire,'CREATE TABLE nr_r(id int PRIMARY KEY)','CREATE TABLE')
        check.query(wire,'INSERT INTO nr_r VALUES(1),(2)','INSERT 0 2')
        data=[(i, i % 3, 1+i%2, format(Decimal(i-180)/8, '.6f'), i%4!=0) for i in range(360)]
        data.extend((i+400,k,ref,n,i%3!=0) for i,(_,k,ref,n,_) in enumerate(data[:90]))
        data.extend(((800,3,1,None,True),(801,0,2,None,False)))
        for start in range(0,len(data),128): insert(data[start:start+128])
        report = expected(data)
        for memory in ('16MB','64kB'):
            check.query(wire,f"SET work_mem='{memory}'",'SET')
            for fmt in (None,0):
                check.query(wire,MAIN,f'SELECT {len(report)}',report,FIELDS,fmt=fmt)
            plan(MAIN, spill=memory=='64kB', mixed=memory=='64kB')

        huge = '8'*1000
        edge=[(90,('12.50','-2.25')),(91,('1','1.00','1.00000','-0.0','0.00','2.020')),
              (92,('NaN','NaN','Infinity')),(93,('-Infinity','Infinity')),(94,('-Infinity','7.50')),
              (95,(huge,huge,'-'+huge,'-'+huge)),(96,(huge,huge)),(97,('0.'+'0'*1000,))]
        insert([(1000+key*10+j,key,1,n,True) for key,values in edge for j,n in enumerate(values)])
        check.query(wire,'SELECT sum(l.n) AS s, avg(l.n) AS a' + SOURCE + 'WHERE l.k=90 GROUP BY ()',
                    'SELECT 1',[('10.25','5.1250000000000000')],[('s',1700),('a',1700)],fmt=0)
        sql = 'SELECT sum(l.n) AS s, avg(l.n) AS a' + SOURCE + 'WHERE l.k=90 GROUP BY ()'
        frames=wire.exchange(wire.parse(sql)+wire.bind(result_format=1)+wire.describe_portal()+wire.execute()+wire.packet(b'S'))
        assert [body for kind,body in frames if kind==b'E']==[], frames
        assert [body for kind,body in frames if kind==b'C']==[b'SELECT 1\0']
        assert [(f[3],f[-1]) for f in client.row_description_fields(frames)]==[(1700,1),(1700,1)]
        assert client.data_row_values(frames)==[[pack('!hhHHHH',2,0,0,2,10,2500),
                                                 pack('!hhHHHH',2,0,0,16,5,1250)]]
        check.cases += 1
        parameterized = 'SELECT sum(l.n+$1::numeric) AS s' + SOURCE + 'WHERE l.k=90 GROUP BY ()'
        plan_name = b'nr_sum_param'
        frames = wire.exchange(wire.parse(parameterized,plan_name,(1700,))+wire.packet(b'S'))
        assert frames==[(b'1',b''),(b'Z',b'I')],frames
        for parameter, result in ((b'0.125','10.500'),(None,None),(b'-0.125','10.000')):
            frames = wire.exchange(wire.bind(plan_name,(parameter,),0)+wire.describe_portal()+wire.execute()+wire.packet(b'S'))
            wire.check(parameterized,frames,rows=[(result,)],fields=[('s',1700)])
            check.cases += 1
        implicit = ('SELECT (SELECT sum(nr_l.n) FROM nr_l WHERE k=90) AS s, '
                    '(SELECT count(DISTINCT nr_l.n) FROM nr_l WHERE k=91) AS d')
        check.query(wire,implicit,'SELECT 1',[('10.25',3)],[('s',1700),('d',20)])
        check.query(wire,'SELECT count(DISTINCT l.n) AS d,sum(l.n) AS s,round(sum(DISTINCT l.n),5) AS ds,'
                    'round(avg(DISTINCT l.n),5) AS da'+SOURCE+'WHERE l.k=91 GROUP BY ()',
                    'SELECT 1',[(3,'5.02000','3.02000','1.00667')],[('d',20),('s',1700),('ds',1700),('da',1700)])
        check.query(wire,'SELECT l.k,count(DISTINCT l.n) AS d,sum(l.n) AS s,avg(DISTINCT l.n) AS a' + SOURCE +
                    'WHERE l.k BETWEEN 92 AND 94 GROUP BY l.k ORDER BY l.k','SELECT 3',
                    [(92,2,'NaN','NaN'),(93,2,'NaN','NaN'),(94,2,'-Infinity','-Infinity')],
                    [('k',23),('d',20),('s',1700),('a',1700)])
        check.query(wire,'SELECT sum(l.n),avg(l.n)' + SOURCE + 'WHERE l.k=95 GROUP BY ()',
                    'SELECT 1',[('0','0.00000000000000000000')])
        check.query(wire,'SELECT avg(l.n)' + SOURCE + 'WHERE l.k=96 GROUP BY ()','SELECT 1',[(huge,)])
        check.query(wire,'SELECT sum(l.n),avg(l.n)' + SOURCE + 'WHERE l.k=97 GROUP BY ()',
                    'SELECT 1',[('0.'+'0'*1000,'0.'+'0'*1000)])
        check.query(wire,'SELECT count(DISTINCT l.n),sum(l.n),avg(DISTINCT l.n)' + SOURCE + 'WHERE false GROUP BY ()',
                    'SELECT 1',[(0,None,None)])
        check.query(wire,'SELECT sum(l.n ORDER BY l.id),avg(l.n ORDER BY l.n DESC)' + SOURCE +
                    'WHERE l.k=90 GROUP BY ()','SELECT 1',[('10.25','5.1250000000000000')])
        check.query(wire,'CREATE SEQUENCE nr_order_seq','CREATE SEQUENCE')
        check.query(wire,"SELECT sum(l.n ORDER BY nextval('nr_order_seq')) FILTER (WHERE l.on_sale)" + SOURCE +
                    'WHERE l.id BETWEEN 0 AND 5 GROUP BY ()','SELECT 1',[('-88.625000',)])
        check.query(wire,"SELECT currval('nr_order_seq')",'SELECT 1',[(4,)])
        check.query(wire,'SELECT sum(l.n ORDER BY 1/(l.id-5))' + SOURCE +
                    'WHERE l.id BETWEEN 0 AND 5 GROUP BY ()',state='22012')

        groups=[(3000+j, 200+j//2, 1, format(Decimal(j//2)/16, '.6f'), True) for j in range(160)]
        insert(groups)
        grouped = ('SELECT count(*) FROM (SELECT l.k,sum(DISTINCT l.n) AS s' + SOURCE +
                   "WHERE l.k>=200 GROUP BY l.k,repeat('w',1000) HAVING sum(DISTINCT l.n)>=0) groups")
        check.query(wire,grouped,'SELECT 1',[(80,)])
        # Combining distinct integer/decimal with group partitions must not
        # split a previously deferred group after another reducer frees space.
        combined = ('SELECT l.k,GROUPING(l.k) AS g,count(DISTINCT l.id) AS d,sum(DISTINCT l.n) AS s' + SOURCE +
                    "WHERE l.k>=200 GROUP BY ROLLUP((l.k,repeat('w',1000))) ORDER BY g,l.k")
        combined_rows = [(200+i,0,2,format(Decimal(i)/16,'.6f')) for i in range(80)]
        combined_rows.append((None,1,160,'197.500000'))
        check.query(wire,combined,'SELECT 81',combined_rows,[('k',23),('g',23),('d',20),('s',1700)])
        plan(combined,spill=True,group_spill=True)

        if not reference:
            check.query(wire,'SELECT sum(l.n)' + SOURCE + 'WHERE l.k=96 GROUP BY ()',state='22003')
            if tapes() is not None:
                assert not tapes()
                with socket.create_connection(('127.0.0.1',server['port']),timeout=runner.wire_timeout()) as cancel:
                    pid,secret=client.startup(cancel,'alice','info')
                    check.query(Wire(client,cancel),"SET work_mem='64kB'",'SET')
                    begin_tape(cancel)
                    client.send_cancel_request(server['port'],pid,secret)
                    frames=client.read_until_ready(cancel)
                    assert [client.diagnostic_fields(body)[b'C'] for kind,body in frames if kind==b'E']==[b'57014']
                    assert frames[-1]==(b'Z',b'I') and not tapes()
                    check.cases += 1
            check.query(wire,'BEGIN','BEGIN',ready=b'T')
            changed=(5000,0,1,'9000.250000',True)
            insert([changed],ready=b'T')
            check.query(wire,MAIN,f'SELECT {len(report)}',expected(data+[changed]),FIELDS,ready=b'T')
            if tapes() is not None: begin_tape(wire.sock)
            runner.restart_ours_after_crash(server,client)
            wire=Wire(client,server['sock'])
            check.query(wire,"SET work_mem='64kB'",'SET')
            check.query(wire,MAIN,f'SELECT {len(report)}',report,FIELDS,fmt=0)
            assert not list(Path(server['dir']).glob('.dbms-sort-*'))
        print(f'{check.cases} checks passed for exact decimal aggregation and bounded DISTINCT.')
    finally:
        if reference: sock.close()
        else: runner.stop_ours(server)


if __name__=='__main__':
    main()
