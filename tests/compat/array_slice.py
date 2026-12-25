"""One array slice per receiver, including expressions and omitted endpoints."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire


def check_array_slices(review, sql):
    sql('CREATE TABLE grids(id integer PRIMARY KEY, m integer[], lo int, hi int, v varchar(2)[])')
    sql("""INSERT INTO grids VALUES
        (1,'[0:1][2:4]={{11,12,13},{21,22,23}}',0,1,'{aa,b}'),
        (2,'[-1:2]={5,6,7,8}',-1,1,NULL),(3,'{}',1,NULL,NULL),(4,NULL,1,2,NULL)""")
    sql('SELECT m[lo:hi] FROM grids ORDER BY id',
        rows=[['{{11,12,13},{21,22,23}}'], ['{5,6,7}'], [None], [None]])
    sql('SELECT m[lo+1:hi][3:],m[:][3],m[1][2:3] FROM grids WHERE id=1',
        rows=[['{{22,23}}', '{{11,12},{21,22}}', '{{21,22}}']])
    sql('SELECT m[hi:lo],m[:][:],m[NULL:],(m[lo:hi])[1] FROM grids WHERE id=2',
        rows=[['{}', '{}', None, '5']])
    sql('SELECT m[(SELECT 0):hi],m[lo:abs(lo)],m[1.5:3] FROM grids WHERE id=2',
        rows=[['{6,7}', '{5,6,7}', '{8}']])
    sql('SELECT m[lo:hi] AS window FROM grids ORDER BY window', state='42601')
    sql('SELECT m[lo:hi] AS window FROM grids WHERE id=2 ORDER BY "window"', rows=[['{5,6,7}']])
    for expr, state in [
        ('m[absent:1]', '42703'), ("m['bad':]", '22P02'), ('m[true:1]', '42804'),
        ("m[1:'2'::text]", '42804'), ('m[1:2:3]', '42601'), ('m[1:2', '42601'),
        ('m[:][:][:][:][:][:][:]', '54000')
    ]:
        sql(f'SELECT {expr} FROM grids WHERE id=99', state=state)
    sql('SELECT m[1:2147483648] FROM grids WHERE id=2', state='22003')
    sql('SELECT m[NULL:1/0] FROM grids WHERE id=2', state='22012')
    sql('CREATE SEQUENCE slice_calls')
    sql("SELECT m[nextval('slice_calls')-2:nextval('slice_calls')] FROM grids WHERE id=2",
        rows=[['{6,7}']])
    sql("SELECT m[nextval('slice_calls'):] FROM grids WHERE id=4", rows=[[None]])
    sql("SELECT currval('slice_calls')", rows=[['2']])

    sql('CREATE TABLE slice_virtual(id int, part integer[] GENERATED ALWAYS AS '
        '((ARRAY[NULL,id,id+1])[2:3]) VIRTUAL)')
    sql('INSERT INTO slice_virtual(id) VALUES(4)')
    sql('UPDATE slice_virtual SET id=id RETURNING ROW(part)', rows=[['("{4,5}")']], tag='UPDATE 1')
    for i in (5, 6):
        sql('UPDATE slice_virtual SET id=id+1 RETURNING part[1:2]',
            rows=[['{%d,%d}' % (i, i+1)]], tag='UPDATE 1')
    sql('SELECT id,part,part[1:1] FROM slice_virtual', rows=[['6','{6,7}','{6}']])

    client = review.client
    # Invalid constant shapes fail before the result description. A repeated
    # constructor using row values keeps its real runtime error boundary.
    for expression, state in (
            ('ARRAY[ARRAY[1],ARRAY[2,3]]', '2202E'),
            ("ARRAY[ARRAY['abc'::character(4)],NULL::pg_catalog.bpchar[]]", '2202E'),
            ('ARRAY[1] || ARRAY[ARRAY[2,3]]', '2202E'),
            ("ARRAY[ARRAY[B'01']] || B'1'", '22000'),
            ("ARRAY[B'" + '1' * 33 + "']::integer[]", '22003'),
            ("CAST(ARRAY[B'" + '1' * 65 + "'] AS bigint[])", '22003')):
        query = 'SELECT '+expression+' AS a'
        messages = client.simple_query(review.sock, query)
        actual = ([kind for kind, _ in messages], review.runner.decode_wire_result(messages)[1])
        expected = ([b'E', b'Z'], state)
        assert actual == expected, (query, actual, expected)
    # PostgreSQL reports the surviving constant array's character length
    # even if there are no rows. NULL elements do not make the array NULL.
    for first, second, modifier in (
            ("ARRAY['abc'::character(4)]", "ARRAY['xy'::character(6)]", 8),
            ("ARRAY[NULL::character(4)]", "ARRAY['xy'::character(6)]", 8),
            ("'{}'::character(4)[]", "NULL::character(6)[]", 8),
            ("NULL::character(4)[]", "ARRAY['xy'::character(6)]", 10),
            ("ARRAY[id::character(4)]", "ARRAY['xy'::character(6)]", -1)):
        query = f'SELECT COALESCE({first},{second}) AS v FROM grids WHERE false'
        messages = client.simple_query(review.sock, query)
        assert [k for k, _ in messages] == [b'T', b'C', b'Z'], messages
        assert client.row_description_fields(messages) == [(b'v', 0, 0, 1014, -1, modifier, 0)], messages
    sql('SELECT ARRAY[ARRAY[1,NULL],ARRAY[3,4]] AS a', rows=[['{{1,NULL},{3,4}}']])
    sql('SELECT ARRAY[1,2] || ARRAY[ARRAY[3,4]] AS a', rows=[['{{1,2},{3,4}}']])
    sql("SELECT ARRAY[nextval('slice_calls'),id] FROM grids WHERE id<3 ORDER BY id",
        rows=[['{3,1}'], ['{4,2}']])

    # A scalar-only source can still project a newly constructed array.
    sql("SELECT ARRAY[x,2] AS a FROM (VALUES (1),(3)) v(x) ORDER BY x",
        rows=[['{1,2}'], ['{3,2}']])
    sql("SELECT ARRAY[ARRAY[1],ARRAY[2,3]] AS a FROM (SELECT 1 AS x) v WHERE false",
        state='2202E')
    wire = Wire(client, review.sock, True)
    for source in ('(VALUES (1)) v(x)', '(SELECT 1 AS x) v'):
        for fmt in (0, 1):
            query = 'SELECT ARRAY[x,2] AS a FROM '+source
            reply = wire.exchange(wire.parse(query) + wire.packet(b'D', b'S\0') +
                                  wire.bind(result_format=fmt) + wire.describe_portal() +
                                  wire.execute() + wire.packet(b'S'))
            assert [kind for kind, _ in reply] == [b'1', b't', b'T', b'2', b'T', b'D', b'C', b'Z'], reply
            for pos, output in ((2, 0), (4, fmt)):
                expected = (b'a', 0, 0, 1007, -1, -1, output)
                assert client.row_description_fields([reply[pos]]) == [expected], reply
            data = binary_array(23, [pack('!i', i) for i in (1, 2)], [(2, 1)]) if fmt else b'{1,2}'
            assert client.data_row_values(reply) == [[data]], reply
    query = 'SELECT m[$1:][$2:4] FROM grids WHERE id=1'
    field = (b'm', 0, 0, 1007, -1, -1)
    for fmt in (0, 1):
        args = (pack('!i', 0), pack('!i', 3)) if fmt else (b'0', b'3')
        result = wire.exchange(wire.parse(query) + wire.packet(b'D', b'S\0') +
                               wire.bind(arguments=args, input_formats=(fmt,), result_format=fmt) +
                               wire.describe_portal() + wire.execute() + wire.packet(b'S'))
        assert [kind for kind, _ in result] == [b'1', b't', b'T', b'2', b'T', b'D', b'C', b'Z'], result
        assert result[1][1] == pack('!HII', 2, 23, 23), result
        for pos, output in ((2, 0), (4, fmt)):
            assert client.row_description_fields([result[pos]]) == [field + (output,)], result
        values = [pack('!i', i) for i in (12, 13, 22, 23)]
        expected = binary_array(23, values, [(2, 1), (2, 1)]) if fmt else b'{{12,13},{22,23}}'
        assert client.data_row_values(result) == [[expected]], result

    sql('CHECKPOINT')
    sql('UPDATE grids SET m[1:1][2:3]=m[0:0][3:4] WHERE id=1')
    sql('BEGIN', ready=b'T')
    sql('UPDATE grids SET m=m[1:1][3:4] WHERE id=1', ready=b'T')
    if review.server:
        review.runner.restart_ours_after_crash(review.server, client)
        review.sock = review.server['sock']
    else:
        sql('ROLLBACK')
    sql('SELECT m,m[1:1][:] FROM grids WHERE id=1',
        rows=[['[0:1][2:4]={{11,12,13},{12,13,23}}', '{{12,13,23}}']])
