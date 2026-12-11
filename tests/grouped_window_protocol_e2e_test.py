#!/usr/bin/env python3
"""Windows read group output, HAVING filters, and typed subtotal keys."""
import json
import os
from pathlib import Path
import socket
import sys
from time import monotonic, sleep

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


JOIN = ' FROM gw_l l LEFT JOIN gw_r r ON l.k=r.k '
RANK = ('SELECT l.k,sum(l.n) AS total,row_number() OVER (ORDER BY sum(l.n) DESC,l.k) AS pos' + JOIN +
        'GROUP BY l.k ORDER BY l.k')
RANK_ROWS = [(1,5,3),(2,7,2),(3,9,1),(None,4,4)]
RANK_FIELDS = [('k',23),('total',20),('pos',20)]


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None
    if reference:
        host,port,user,database,password = runner._reference_connection_settings()
        sock=socket.create_connection((host,port),timeout=runner.wire_timeout())
        client.startup_reference(sock,user,database,password)
        runner.verify_reference_version(client,sock)
    else:
        server=runner.start_ours(client)
        sock=server['sock']
    wire=Wire(client,sock)
    check=Checks(client)

    def analyze(sql, window_rows, *, spilled=False, expect_no_final_sort=False):
        frames=wire.send_statements('EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) '+sql)
        rows,state,message,_,_=runner.decode_wire_result(frames)
        assert state is None and len(rows)==1,(sql,state,message)
        def walk(node, children):
            yield node
            for child in node.get(children,[]): yield from walk(child,children)
        if reference:
            nodes=list(walk(json.loads(rows[0][0])[0]['Plan'],'Plans'))
            windows=[node for node in nodes if node['Node Type']=='WindowAgg']
            assert windows and all(node['Actual Rows']==window_rows for node in windows),nodes
        else:
            nodes=list(walk(json.loads(rows[0][0])['plan'],'children'))
            windows=[node for node in nodes if node['nodeType']=='WindowAgg']
            assert windows and all(node['actualRows']==window_rows for node in windows),nodes
            group,=(node for node in nodes if node['nodeType']=='TypedGroupAggregate')
            assert group['actualRows']==window_rows,group
            assert (group['groupMethod']=='hash batches')==spilled,group
            # The ordered window already produces the top-level order.
            if expect_no_final_sort:
                assert not any(node['nodeType']=='TypedSort' for node in nodes),nodes
        check.cases += 1

    def tapes():
        files=Path('/proc')/str(server['process'].pid)/'fd'
        if not files.is_dir(): return None
        result=[]
        for fd in files.iterdir():
            try:
                if runner.is_query_scratch_target(server['dir'], (target := os.readlink(fd))): result.append(target)
            except FileNotFoundError:
                pass
        return result

    def start_spill(socket_):
        # No DISTINCT aggregate or final sort. These are grouping batches.
        sql=('SELECT row_number() OVER (ORDER BY a.k,b.k) FROM gw_big a CROSS JOIN gw_big b '
             "GROUP BY a.k,b.k,repeat('w',1200)")
        socket_.sendall(client.typed(b'Q',sql.encode()+b'\0'))
        end=monotonic()+min(18,runner.wire_timeout())
        while monotonic()<end:
            paths=tapes()
            if paths and all(path.endswith(' (deleted)') for path in paths): return
            assert server['process'].poll() is None
            sleep(.01)
        raise AssertionError('grouped window query never opened a temporary file')

    try:
        for sql,tag in (
            ('CREATE TABLE gw_l(k int,n int)','CREATE TABLE'),
            ('CREATE TABLE gw_r(k int PRIMARY KEY)','CREATE TABLE'),
            ('INSERT INTO gw_l VALUES(1,2),(1,3),(2,7),(3,9),(NULL,4)','INSERT 0 5'),
            ('INSERT INTO gw_r VALUES(1),(2)','INSERT 0 2'),
        ): check.query(wire,sql,tag)
        for fmt in (None,0,1):
            check.query(wire,RANK,'SELECT 4',RANK_ROWS,RANK_FIELDS,fmt=fmt)
            check.query(wire,RANK.replace(JOIN,' FROM gw_l l '),'SELECT 4',RANK_ROWS,RANK_FIELDS,fmt=fmt)
        check.query(wire,RANK.removesuffix('ORDER BY l.k')+'ORDER BY pos',
                    'SELECT 4',sorted(RANK_ROWS,key=lambda row:row[2]),RANK_FIELDS,fmt=1)

        check.query(wire,'SELECT l.k,row_number() OVER (ORDER BY sum(l.n) DESC) AS pos'+JOIN+
                    'GROUP BY l.k ORDER BY l.k','SELECT 4',[(k,p) for k,_,p in RANK_ROWS],[('k',23),('pos',20)])
        check.query(wire,'SELECT l.k'+JOIN+'GROUP BY l.k ORDER BY row_number() OVER (ORDER BY sum(l.n) DESC)',
                    'SELECT 4',[(3,),(2,),(1,),(None,)],[('k',23)],fmt=1)
        check.query(wire,'SELECT row_number() OVER (ORDER BY sum(l.n)) AS p'+JOIN,'SELECT 1',[(1,)],[('p',20)])
        check.query(wire,'SELECT row_number() OVER (ORDER BY sum(l.n)) AS p'+JOIN+'WHERE false',
                    'SELECT 1',[(1,)],[('p',20)],fmt=1)
        check.query(wire,'SELECT l.k,row_number() OVER (ORDER BY l.k) AS p'+JOIN+
                    'WHERE false GROUP BY l.k','SELECT 0',[],[('k',23),('p',20)],fmt=1)
        check.query(wire,'SELECT 1 AS one FROM gw_l WINDOW w AS (ORDER BY count(*))',
                    'SELECT 1',[(1,)],[('one',23)])

        having=('SELECT l.k,count(*) OVER () AS groups,'
                'sum(sum(l.n)) FILTER (WHERE l.k>=2) OVER () AS selected'+JOIN+
                'GROUP BY l.k HAVING sum(l.n)>4 ORDER BY l.k')
        check.query(wire,having,'SELECT 3',[(1,3,16),(2,3,16),(3,3,16)],
                    [('k',23),('groups',20),('selected',1700)])
        analyze(having,3)
        named=('SELECT l.k,GROUPING(l.k) AS g,sum(l.n) AS n,row_number() OVER positions AS p,'
               'sum(sum(l.n)) OVER (positions ROWS UNBOUNDED PRECEDING) AS running'+JOIN+
               'GROUP BY ROLLUP(l.k) WINDOW mask_w AS (PARTITION BY GROUPING(l.k)), '
               'positions AS (mask_w ORDER BY sum(l.n) DESC) ORDER BY g,l.k NULLS LAST')
        check.query(wire,named,'SELECT 5',[(1,0,5,3,21),(2,0,7,2,16),(3,0,9,1,9),(None,0,4,4,25),(None,1,25,1,25)],
                    [('k',23),('g',23),('n',20),('p',20),('running',1700)],fmt=0)
        computed=('SELECT l.k+1 AS k,GROUPING(l.k+1) AS g,'
                  'first_value(l.k+1) OVER(ORDER BY l.k+1) AS first,'
                  'count(*) OVER(PARTITION BY GROUPING(l.k+1)) AS n,rank() OVER(ORDER BY l.k+1) AS p'+JOIN+
                  'GROUP BY ROLLUP(l.k+1) ORDER BY g,k')
        check.query(wire,computed,'SELECT 5',[(2,0,2,4,1),(3,0,2,4,2),(4,0,2,4,3),(None,0,2,4,4),(None,1,2,1,4)],
                    [('k',23),('g',23),('first',23),('n',20),('p',20)],fmt=1)
        check.query(wire,'SELECT v,count(*) AS n,count(*) OVER () AS groups '
                    'FROM (VALUES (1),(1),(2)) t(v) GROUP BY ALL GROUPING SETS((v),(v),()) ORDER BY v',
                    'SELECT 5',[(1,2,5),(1,2,5),(2,1,5),(2,1,5),(None,3,5)])
        check.query(wire,'SELECT row_number() OVER(ORDER BY count(*)) AS p,count(*) AS n '
                    'WHERE false GROUP BY ()','SELECT 1',[(1,0)],[('p',20),('n',20)],fmt=1)
        check.query(wire,'SELECT * FROM ('+RANK+') g ORDER BY g.k','SELECT 4',RANK_ROWS,RANK_FIELDS,fmt=1)
        check.query(wire,'WITH g AS ('+RANK+') SELECT max(pos) AS last FROM g','SELECT 1',[(4,)],[('last',20)])
        check.query(wire,'SELECT l.k,first_value((SELECT l.k)) OVER(ORDER BY l.k) AS f'+JOIN+
                    'GROUP BY l.k ORDER BY l.k','SELECT 4',[(1,1),(2,1),(3,1),(None,1)],[('k',23),('f',23)],fmt=1)

        bound=('SELECT l.k,row_number() OVER (ORDER BY sum(l.n) DESC) AS p'+JOIN+
               'WHERE l.n >= $1 GROUP BY l.k ORDER BY l.k')
        name=b'gw_param'
        assert wire.exchange(wire.parse(bound,name,(23,))+wire.packet(b'S'))==[(b'1',b''),(b'Z',b'I')]
        for parameter,wanted in ((b'6',[('2','2'),('3','1')]),(None,[]),(b'1',[(k,p) for k,_,p in RANK_ROWS])):
            result=wire.exchange(wire.bind(name,(parameter,),0)+wire.describe_portal()+wire.execute()+wire.packet(b'S'))
            expected=[(None if k is None else str(k),str(p)) for k,p in wanted]
            wire.check(bound,result,rows=expected,tag=f'SELECT {len(expected)}',fields=[('k',23),('p',20)])
            check.cases += 1

        for sql,state in (
            ('SELECT l.k,row_number() OVER (ORDER BY l.n)'+JOIN+'GROUP BY l.k LIMIT 0','42803'),
            ('SELECT l.k,row_number() OVER (PARTITION BY l.n)'+JOIN+'GROUP BY l.k','42803'),
            ('SELECT l.k,sum(1) FILTER (WHERE l.n>0) OVER ()'+JOIN+'GROUP BY l.k','42803'),
            ('SELECT l.k,sum(1) FILTER (WHERE sum(l.n)>0) OVER ()'+JOIN+'GROUP BY l.k','42803'),
            ('SELECT l.k,sum(1) FILTER (WHERE GROUPING(l.k)=0) OVER ()'+JOIN+'GROUP BY ROLLUP(l.k)','42803'),
            ('SELECT l.k,row_number() OVER w'+JOIN+'GROUP BY l.k WINDOW w AS (ORDER BY l.n)','42803'),
            ('SELECT l.k FROM gw_l l GROUP BY l.k WINDOW unused AS (PARTITION BY l.n)','42803'),
            ('SELECT l.k,row_number() OVER (ORDER BY sum(l.n))'+JOIN,'42803'),
            ('SELECT count(*)'+JOIN+'HAVING row_number() OVER ()=1','42P20'),
            ('SELECT sum(row_number() OVER ())'+JOIN+'GROUP BY l.k','42803'),
            ('SELECT row_number() OVER ()'+JOIN+'GROUP BY 1','42P20'),
            ('SELECT sum(1) OVER (ORDER BY l.k ROWS BETWEEN sum(2) PRECEDING AND CURRENT ROW)'+JOIN+
             'GROUP BY l.k','42803'),
        ): check.query(wire,sql,state=state)

        check.query(wire,'CREATE ROLE gw_reader','CREATE ROLE')
        check.query(wire,'GRANT SELECT (k) ON gw_l TO gw_reader','GRANT')
        check.query(wire,'GRANT SELECT (k) ON gw_r TO gw_reader','GRANT')
        check.query(wire,'SET ROLE gw_reader','SET')
        check.query(wire,'SELECT l.k,row_number() OVER (ORDER BY sum(l.n))'+JOIN+'GROUP BY l.k LIMIT 0',
                    state='42501',fmt=1)
        check.query(wire,'SELECT l.k,row_number() OVER (ORDER BY l.k) AS p'+JOIN+'GROUP BY l.k ORDER BY l.k',
                    'SELECT 4',[(1,1),(2,2),(3,3),(None,4)],[('k',23),('p',20)],fmt=1)
        check.query(wire,'RESET ROLE','RESET')

        check.query(wire,'CREATE TABLE gw_big(k int,ref int)','CREATE TABLE')
        check.query(wire,'INSERT INTO gw_big VALUES '+','.join(f'({k},1)' for k in range(96) for _ in range(2)),
                    'INSERT 0 192')
        big=('SELECT l.k,count(*) AS n,row_number() OVER(ORDER BY l.k) AS pos,max(count(*)) OVER() AS widest '
             "FROM gw_big l JOIN gw_r r ON l.ref=r.k GROUP BY l.k,repeat('w',1200) ORDER BY l.k")
        big_rows=[(i,2,i+1,2) for i in range(96)]
        for budget in ('16MB','64kB'):
            check.query(wire,f"SET work_mem='{budget}'",'SET')
            check.query(wire,big,'SELECT 96',big_rows,[('k',23),('n',20),('pos',20),('widest',20)],fmt=1)
            analyze(big,96,spilled=budget=='64kB',expect_no_final_sort=True)

        if not reference:
            if tapes() is not None:
                assert not tapes()
                with socket.create_connection(('127.0.0.1',server['port']),timeout=runner.wire_timeout()) as cancel:
                    pid,secret=client.startup(cancel,'alice','info')
                    check.query(Wire(client,cancel),"SET work_mem='64kB'",'SET')
                    start_spill(cancel)
                    client.send_cancel_request(server['port'],pid,secret)
                    frames=client.read_until_ready(cancel)
                    assert [client.diagnostic_fields(body)[b'C'] for kind,body in frames if kind==b'E']==[b'57014']
                    assert frames[-1]==(b'Z',b'I') and not tapes()
                    check.cases += 1
            check.query(wire,'BEGIN','BEGIN',ready=b'T')
            check.query(wire,'INSERT INTO gw_big VALUES(96,1),(96,1)','INSERT 0 2',ready=b'T')
            check.query(wire,big,'SELECT 97',big_rows+[(96,2,97,2)],ready=b'T')
            if tapes() is not None: start_spill(wire.sock)
            runner.restart_ours_after_crash(server,client)
            wire=Wire(client,server['sock'])
            check.query(wire,big,'SELECT 96',big_rows)
            assert not list(Path(server['dir']).glob('.dbms-sort-*'))
        print(f'{check.cases} checks passed for window functions over grouped results.')
    finally:
        if reference: sock.close()
        else: runner.stop_ours(server)


if __name__=='__main__':
    main()
