#!/usr/bin/env python3
"""Window lookahead and lookbehind use owning snapshots under work_mem."""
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


COUNT = 192
WINDOWS = ('SELECT k,row_number() OVER w AS position,'
           'substring(lag(txt,23) OVER w,1,5) AS prior,'
           'substring(lead(txt,19) OVER w,1,5) AS later,'
           'sum(n) FILTER (WHERE k%2=0) OVER sliding AS total '
           'FROM wp_data WINDOW w AS (PARTITION BY p ORDER BY k),'
           'sliding AS (w ROWS BETWEEN 5 PRECEDING AND 3 FOLLOWING) ORDER BY p,k')
FIELDS = [('k',23),('position',20),('prior',25),('later',25),('total',20)]
PARTITION_TOTAL = 'SELECT count(*) OVER () AS total FROM wp_data LIMIT 2'


def expected_rows():
    def text(k):
        return f'r{k:04d}' if k % 17 else None
    result = []
    for k in range(COUNT):
        first = k - k % 64
        last = first + 63
        result.append((k, k-first+1, text(k-23) if k-23>=first else None,
                       text(k+19) if k+19<=last else None,
                       sum(j-31 for j in range(max(k-5,first),min(k+3,last)+1) if j%2==0)))
    return result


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

    def analyze(sql, *, spilled, stages=1, expected_reads=None, grouped=False):
        frames=wire.send_statements('EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) '+sql)
        rows,state,message,_,_=runner.decode_wire_result(frames)
        assert state is None and len(rows)==1,(sql,state,message)
        if not reference:
            def nodes(node):
                yield node
                for child in node.get('children',[]):yield from nodes(child)
            plan=list(nodes(json.loads(rows[0][0])['plan']))
            if grouped:
                group,=(n for n in plan if n['nodeType']=='TypedGroupAggregate')
                assert group['groupMethod']=='hash batches',group
            windows=[n for n in plan if n['nodeType']=='WindowAgg']
            assert len(windows)==stages,windows
            for window in windows:
                assert window['windowRowStorage']==('disk' if spilled else 'memory'),window
                assert int(window['windowPayloadSpilledRows'])==(COUNT if spilled else 0),window
                assert (int(window['windowPayloadSpillBytes'])>0)==spilled,window
                if spilled:
                    assert int(window['windowPayloadPeakBytes'])<=64*1024,window
                    if expected_reads is not None:
                        assert int(window['windowPayloadReadRows'])==expected_reads,window
                else:
                    assert int(window['windowPayloadReadRows'])==0,window
        check.cases += 1

    def tapes():
        files = Path('/proc')/str(server['process'].pid)/'fd'
        if not files.is_dir(): return None
        out = []
        for fd in files.iterdir():
            try:
                if runner.is_query_scratch_target(server['dir'], (link := os.readlink(fd))): out.append(link)
            except FileNotFoundError:
                pass
        return out

    def start_write(socket_):
        # No GROUP BY, DISTINCT or trailing ORDER BY. In this plan only
        # the window payload store creates a file, not the key sorter.
        sql = ('SELECT lead(l.txt) OVER (ORDER BY l.k,r.k) '
               'FROM wp_data l CROSS JOIN wp_data r')
        socket_.sendall(client.typed(b'Q',sql.encode()+b'\0'))
        until=monotonic()+min(18,runner.wire_timeout())
        while monotonic()<until:
            files=tapes()
            if files and all(path.endswith(' (deleted)') for path in files):return
            assert server['process'].poll() is None
            sleep(.01)
        raise AssertionError('window did not start writing its payload file')

    try:
        check.query(wire,'CREATE TABLE wp_data(k int PRIMARY KEY,p int,n int,txt text,cells int[])','CREATE TABLE')
        # Heap order differs from the window order. Equal-key stages still
        # read their actual sequence of already-evaluated typed keys.
        fixture=[]
        for i in range(COUNT):
            k=(i*53)%COUNT
            payload=f"'r{k:04d}' || repeat('xy',420)" if k%17 else 'NULL'
            lo = 0 if k%2==0 else 1
            fixture.append(f"({k},{k//64},{k-31},{payload},'[{lo}:{lo+1}]={{{k},NULL}}'::int[])")
        for start in range(0,COUNT,48):
            check.query(wire,'INSERT INTO wp_data VALUES '+','.join(fixture[start:start+48]),'INSERT 0 48')
        for budget in ('16MB','64kB'):
            check.query(wire,f"SET work_mem='{budget}'",'SET')
            check.query(wire,WINDOWS,f'SELECT {COUNT}',expected_rows(),FIELDS)
            check.query(wire,WINDOWS,f'SELECT {COUNT}',expected_rows(),FIELDS,fmt=1)
            analyze(WINDOWS,spilled=budget=='64kB',stages=2)
            check.query(wire,PARTITION_TOTAL,'SELECT 2',[(COUNT,),(COUNT,)],[('total',20)],fmt=1)
            analyze(PARTITION_TOTAL,spilled=budget=='64kB',expected_reads=2)

        # The binary array's dimension/lower bound, NULL and element OID
        # must survive the whole path, not just the display spelling.
        array_query = ('SELECT k,lag(cells) OVER (ORDER BY k) AS previous FROM wp_data '
                       'ORDER BY k LIMIT 6')
        frames=wire.exchange(wire.parse(array_query)+wire.bind(result_format=1)+wire.describe_portal()+
                             wire.execute()+wire.packet(b'S'))
        assert not [body for kind,body in frames if kind==b'E'],frames
        assert [body for kind,body in frames if kind==b'C']==[b'SELECT 6\0']
        assert [(f[3],f[-1]) for f in client.row_description_fields(frames)]==[(23,1),(1007,1)]
        def binary(previous):
            if previous<0:return None
            return pack('!iiiiiiii',1,1,23,2,previous%2,4,previous,-1)
        assert client.data_row_values(frames)==[[pack('!i',k),binary(k-1)] for k in range(6)]
        check.cases += 1

        check.query(wire,'CREATE SEQUENCE wp_window_seq','CREATE SEQUENCE')
        check.query(wire,"SELECT k,sum(nextval('wp_window_seq')) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) AS passed "
                    'FROM wp_data ORDER BY k LIMIT 6','SELECT 6',[(k,(k+1)*(k+2)//2) for k in range(6)],
                    [('k',23),('passed',1700)],fmt=0)
        check.query(wire,"SELECT currval('wp_window_seq') AS n",'SELECT 1',[(6,)],[('n',20)])
        check.query(wire,'SELECT k,lag(txt) OVER (ORDER BY k) AS v FROM wp_data WHERE false ORDER BY k',
                    'SELECT 0',[],[('k',23),('v',25)],fmt=1)

        check.query(wire,'CREATE TABLE wp_generated(k int,raw text,v int GENERATED ALWAYS AS (length(raw)+k) VIRTUAL)',
                    'CREATE TABLE')
        values=','.join(f"({k},repeat('w',1200))" for k in range(80))
        check.query(wire,'INSERT INTO wp_generated(k,raw) VALUES '+values,'INSERT 0 80')
        generated=('SELECT k,lead(v,2) OVER (ORDER BY k) AS next_v FROM wp_generated ORDER BY k')
        check.query(wire,generated,'SELECT 80',[(k,1202+k if k<78 else None) for k in range(80)],
                    [('k',23),('next_v',23)],fmt=1)
        # A correlated projection still refers to its source's original key.
        check.query(wire,'SELECT k,lead((SELECT wp_data.n),7) OVER (ORDER BY k) AS next_n '
                    'FROM wp_data ORDER BY k LIMIT 4','SELECT 4',[(k,k-24) for k in range(4)],
                    [('k',23),('next_n',23)],fmt=1)

        statement=('SELECT k,lag(n,$1) OVER (ORDER BY k) AS prev FROM wp_data '
                   'WHERE p=$2 ORDER BY k LIMIT 4')
        name=b'wp_offsets'
        assert wire.exchange(wire.parse(statement,name,(23,23))+wire.packet(b'S'))==[(b'1',b''),(b'Z',b'I')]
        for bindings,first,values in (((b'3',b'1'),64,(None,None,None,'33')),
                                      ((b'0',b'0'),0,('-31','-30','-29','-28')),
                                      ((None,b'2'),128,(None,None,None,None))):
            frames=wire.exchange(wire.bind(name,bindings,0)+wire.describe_portal()+wire.execute()+wire.packet(b'S'))
            wire.check(statement,frames,rows=[(str(first+i),v) for i,v in enumerate(values)],
                       tag='SELECT 4',fields=[('k',23),('prev',23)])
            check.cases += 1

        check.query(wire,'CREATE TABLE wp_dim(grp int PRIMARY KEY)','CREATE TABLE')
        check.query(wire,'INSERT INTO wp_dim VALUES(0),(1),(2)','INSERT 0 3')
        key="repeat('g',1200)||l.k::text"
        grouped=('SELECT l.k,substring(lag('+key+') OVER (ORDER BY l.k),1201,24) AS last_key '
                 'FROM wp_data l JOIN wp_dim d ON l.p=d.grp GROUP BY l.k,('+key+') ORDER BY l.k')
        check.query(wire,grouped,f'SELECT {COUNT}',[(k,str(k-1) if k else None) for k in range(COUNT)],
                    [('k',23),('last_key',25)],fmt=1)
        analyze(grouped,spilled=True,grouped=True)

        if not reference:
            if tapes() is not None:
                assert not tapes()
                with socket.create_connection(('127.0.0.1',server['port']),timeout=runner.wire_timeout()) as cancel:
                    pid,secret=client.startup(cancel,'alice','info')
                    check.query(Wire(client,cancel),"SET work_mem='64kB'",'SET')
                    start_write(cancel)
                    client.send_cancel_request(server['port'],pid,secret)
                    frames=client.read_until_ready(cancel)
                    assert [client.diagnostic_fields(body)[b'C'] for kind,body in frames if kind==b'E']==[b'57014']
                    assert frames[-1]==(b'Z',b'I') and not tapes()
                    check.cases += 1
            check.query(wire,'BEGIN','BEGIN',ready=b'T')
            check.query(wire,"INSERT INTO wp_data VALUES(192,3,161,'not committed',NULL)",'INSERT 0 1',ready=b'T')
            check.query(wire,PARTITION_TOTAL,'SELECT 2',[(COUNT+1,),(COUNT+1,)],ready=b'T')
            if tapes() is not None:start_write(wire.sock)
            runner.restart_ours_after_crash(server,client)
            wire=Wire(client,server['sock'])
            check.query(wire,"SET work_mem='64kB'",'SET')
            check.query(wire,WINDOWS,f'SELECT {COUNT}',expected_rows(),FIELDS,fmt=0)
            assert not list(Path(server['dir']).glob('.dbms-sort-*'))
        print(f'{check.cases} checks passed for window payload spilling and typed frame lookups.')
    finally:
        if reference:sock.close()
        else:runner.stop_ours(server)


if __name__=='__main__':
    main()
