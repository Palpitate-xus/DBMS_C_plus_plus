"""Descriptors follow actual source/ordinal, not physical paths or labels."""
import importlib.util
from pathlib import Path
import socket
import struct
import sys
import uuid

from compat.lateral_projection import check_lateral_projection

repo = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('physical_origin_runner', repo/'tests/compat/pg_diff_runner.py')
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)
c = r.load_protocol_client()
reference = '--reference18' in sys.argv[1:]
server = None
if reference:
    host, port, user, database, password = r._reference_connection_settings()
    sock = socket.create_connection((host, port), timeout=15)
    c.startup_reference(sock, user, database, password=password)
else:
    server = r.start_ours(c)
    sock = server['sock']
failures = []
counter = 0

def query(sql):
    messages = c.simple_query(sock, sql)
    result = r.decode_wire_result(messages, include_types=True)
    print('PHYSICAL_ORIGIN', sql, result, flush=True)
    assert result[1] is None, (sql, result)
    return messages

def check(label, actual, expected):
    if actual != expected:
        failures.append((label, actual, expected))
        print('PHYSICAL_ORIGIN_FAILURE', failures[-1], flush=True)

def verify(sql, expected, extended=True, origins=None, rows=None, binary=False):
    global counter
    simple = query(sql)
    descriptions = [c.row_description_fields(simple)]
    if rows is not None:
        check(sql+' rows', c.data_row_values(simple), rows)
    if extended:
        name = ('physical_origin_'+str(counter)).encode()
        counter += 1
        parse = name+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0)
        bind = name+b'\0'+name+b'\0'+struct.pack('!HHH',0,0,0)
        if binary:
            bind = bind[:-2]+struct.pack('!HH',1,1)
        sock.sendall(c.typed(b'P',parse)+c.typed(b'D',b'S'+name+b'\0')+
            c.typed(b'B',bind)+c.typed(b'D',b'P'+name+b'\0')+
            c.typed(b'E',name+b'\0'+struct.pack('!I',0))+c.typed(b'S'))
        messages = c.read_until_ready(sock)
        check(sql+' error', any(kind == b'E' for kind,_ in messages), False)
        fields = [c.row_description_fields([m]) for m in messages if m[0] == b'T']
        check(sql+' Statement/Portal descriptions', len(fields), 2)
        if rows is not None:
            wanted = [[struct.pack('!i',int(key)),value] for key,value in rows] if binary else rows
            check(sql+' portal rows', c.data_row_values(messages), wanted)
        descriptions += fields
    for index, fields in enumerate(descriptions):
        check(sql+' formats '+str(index), [f[6] for f in fields],
              [int(binary and index == 2)]*len(expected))
        actual = [(f[3],f[4],f[5],f[2],bool(f[1])) for f in fields]
        check(sql+' metadata '+str(index), actual, expected)
        if origins is not None:
            check(sql+' relation IDs '+str(index), [f[1] for f in fields], origins)
    return descriptions[0]

try:
    if reference:
        assert r.decode_wire_result(query('SHOW server_version_num'))[0] == [['180006']]
        query('BEGIN')
    table = 'origin_'+uuid.uuid4().hex
    query('CREATE TABLE public.'+table+'(id INT,v VARCHAR(8)[])')
    query('CREATE TEMP TABLE '+table+'(id INT,v VARCHAR(4)[],"V" CHAR(3)[])')
    temp = [(23,4,-1,1,True),(1015,-1,8,2,True),(1014,-1,7,3,True)]
    actual = verify('SELECT * FROM '+table+' WHERE false', temp)
    public = verify('SELECT * FROM public.'+table+' WHERE false',
                    [(23,4,-1,1,True),(1015,-1,12,2,True)])
    check('TEMP/public identities differ', actual[0][1] != public[0][1], True)
    verify('SELECT pg_temp.'+table+'.v FROM pg_temp.'+table+' WHERE false', [temp[1]])
    verify('SELECT "A"."V", "A".v AS "V" FROM '+table+' AS "A" WHERE false', [temp[2],temp[1]])
    verify('SELECT id+1 AS v,v AS id FROM '+table+' WHERE false',
           [(23,4,-1,0,False),temp[1]])
    verify('SELECT v AS "V","V" AS v FROM '+table+' WHERE false', [temp[1],temp[2]])
    verify("SELECT CAST('x' AS TEXT) AS v FROM "+table+' WHERE false', [(25,-1,-1,0,False)])
    verify('WITH '+table+' AS (SELECT 1 AS v) SELECT v FROM '+table,
           [(23,4,-1,0,False)], origins=[0])
    # Both joined sources define c. Verify the exact catalog identity through
    # each projection, even on empty results, independently of OID allocation.
    left, right = 'src_l_'+uuid.uuid4().hex, 'src_r_'+uuid.uuid4().hex
    ids = []
    for source in (left, right):
        query('CREATE TABLE '+source+'(id integer,v text)')
        oid = r.decode_wire_result(query("SELECT oid FROM pg_class WHERE relname='"+source+"'"))[0]
        assert len(oid) == 1 and int(oid[0][0]) > 0
        ids.append(int(oid[0][0]))
    assert ids[0] != ids[1]
    a = '(WITH c AS (SELECT id,v FROM '+left+') SELECT id,v FROM c) a'
    b = '(WITH c AS (SELECT id,v FROM '+right+') SELECT id,v FROM c) b'
    text = (25,-1,-1,2,True)
    verify('SELECT a.v FROM '+a+' ORDER BY a.id', [text], origins=ids[:1])
    verify('SELECT b.v,a.v FROM '+a+' JOIN '+b+' ON a.id=b.id',
           [text,text], origins=ids[::-1])
    verify('SELECT a.v,b.v FROM '+a+', '+b, [text,text], origins=ids)
    verify('SELECT y FROM (SELECT id,v FROM '+left+') q(x,y)', [text], origins=ids[:1])
    # The right subquery reads either its own table or the left input.
    # Check both empty and populated sources with different data and OIDs.
    for populated in (False, True):
        if populated:
            query("INSERT INTO "+left+" VALUES (7,'left side')")
            query("INSERT INTO "+right+" VALUES (8,'right side')")
        for source, origin, value in (
                ('SELECT v FROM '+right, ids[1], b'right side'),
                ('SELECT a.v AS v FROM '+right+' AS a', ids[1], b'right side'),
                ('SELECT a.v AS v FROM '+right+' AS b', ids[0], b'left side'),
                ('SELECT a.v FROM '+right+' AS b', ids[0], b'left side'),
                ('SELECT a.v', ids[0], b'left side'),
                ('SELECT a.v AS v', ids[0], b'left side')):
            sql = 'SELECT a.id,q.v FROM '+left+' a CROSS JOIN LATERAL ('+source+') q ORDER BY a.id'
            for binary in (False, True):
                verify(sql, [(23,4,-1,1,True),text], origins=[ids[0],origin],
                       rows=[[b'7',value]] if populated else [], binary=binary)
    verify('INSERT INTO '+table+' VALUES(1,NULL,NULL) RETURNING v AS "V","V" AS v', [temp[1],temp[2]])
    verify('UPDATE '+table+' AS "A" SET id=id RETURNING "A"."V" AS v,"A".v AS "V"', [temp[2],temp[1]])
    verify('DELETE FROM '+table+' WHERE false RETURNING v,"V"', [temp[1],temp[2]])
    query('CREATE TABLE identity_casts(c character(4), n numeric(6,2))')
    oid = int(r.decode_wire_result(query("SELECT oid FROM pg_class WHERE relname='identity_casts'"))[0][0][0])
    verify('SELECT CAST(c AS character(4)) AS v,n::numeric(6,2) AS w FROM identity_casts',
           [(1042,-1,8,1,True),(1700,-1,393222,2,True)], origins=[oid,oid])
    verify('SELECT c::character(3) AS v,CAST(n AS numeric(6,3)) AS w FROM identity_casts',
           [(1042,-1,7,0,False),(1700,-1,393223,0,False)], origins=[0,0])
    if not reference:
        query('BEGIN')
    check_lateral_projection(c, sock, query)
    if not reference:
        query('ROLLBACK')
    # c is local to the derived source. Analysis must fail at Parse.
    parse = b'\0SELECT id FROM c\0'+struct.pack('!H',0)
    sock.sendall(c.typed(b'P',parse)+c.typed(b'S'))
    messages = c.read_until_ready(sock)
    check('missing source frames', [kind for kind,_ in messages], [b'E',b'Z'])
    check('missing source state', r.decode_wire_result(messages)[1], '42P01')
    assert not failures, failures
    print('[PHYSICAL COLUMN ORIGIN '+('STRICT PG18.6' if reference else 'PROTOCOL')+'] passed', flush=True)
finally:
    if server:
        r.stop_ours(server)
    else:
        c.simple_query(sock,'ROLLBACK')
        sock.close()
