"""Check UPDATE array targets against PostgreSQL, including rollback and wire results."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire


def check_array_updates(review, sql):
    sql('SET search_path=public,pg_catalog')
    sql('CREATE TABLE bins(id integer PRIMARY KEY, a integer[], labels varchar(3)[], prices numeric(5,2)[])')
    sql("""INSERT INTO bins VALUES (1,'{2,4,6}','{"a,b"}',NULL),
        (2,'[0:1]={9,10}',NULL,NULL),(3,NULL,NULL,NULL),(4,'{{1,2},{3,4}}',NULL,NULL)""")
    sql('UPDATE bins SET a[id]=a[3],a[3]=a[1],a[2]=8,a[2]=9 WHERE id=1 RETURNING a',
        rows=[['{6,9,2}']])
    sql("UPDATE bins SET a[:2]=ARRAY[10,11,12],a[3:]=NULL WHERE id=1 RETURNING a",
        rows=[['{10,11,2}']])
    sql('UPDATE bins SET a[-3]=-1,a[3]=100 WHERE id=2 RETURNING a',
        rows=[['[-3:3]={-1,NULL,NULL,9,10,NULL,100}']])
    sql('UPDATE bins SET a[2:1]=ARRAY[5] WHERE id=3 RETURNING a', rows=[['{}']])
    sql('UPDATE bins SET a[3:1]=ARRAY[5] WHERE id=3', state='54000')
    sql('UPDATE bins SET a[-2]=NULL WHERE id=3 RETURNING a', rows=[['[-2:-2]={NULL}']])
    sql("UPDATE bins SET a[1:2][2:2]='{7,8}',a[2][1]=42 WHERE id=4 RETURNING a",
        rows=[['{{1,7},{42,8}}']])
    sql("UPDATE bins SET labels[1]='x,y',prices[1]=3.456 WHERE id=1 RETURNING labels,prices",
        rows=[['{"x,y"}', '{3.46}']])
    for target, state in [
        ('a[NULL]=1', '22004'), ('a[2:1]=ARRAY[5]', '2202E'), ('a[1:2]=ARRAY[5]', '2202E'),
        ('a[1]=DEFAULT', '0A000'), ('a[1]=4,a=ARRAY[3]', '42601'), ('a[1]=ARRAY[1]', '42804'),
        ('a[2147483647]=1', '54000'), ('a[-2147483648]=1', '54000'), ('prices[1]=9999', '22003'),
        ("labels[1]='abcd'", '22001'), ("labels[1:2]='{abc,defg}'", '22001'),
        ("labels[1:2]=ARRAY['abc','defg']", '22001')
    ]:
        sql(f'UPDATE bins SET {target} WHERE id=1', state=state)
    sql("UPDATE bins SET a[1]='bad' WHERE id=999", state='22P02')
    sql('UPDATE bins SET a[1][3]=8 WHERE id=4', state='2202E')
    sql('UPDATE bins SET a[1]=3', state='2202E')
    sql('SELECT a FROM bins WHERE id=1', rows=[['{10,11,2}']])

    # Bind the index and the replacement separately. A binary result must
    # retain the non-default lower bound and all intervening NULL slots.
    wire = Wire(review.client, review.sock, True)
    query = 'UPDATE bins SET a[$1]=$2 WHERE id=2 RETURNING a'
    result = wire.exchange(wire.parse(query, oids=(23, 23)) +
                           wire.bind(arguments=(b'-1', b'12'), result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b'S'))
    assert [kind for kind, _ in result] == [b'1', b'2', b'T', b'D', b'C', b'Z'], result
    cells = [None if i is None else pack('!i', i) for i in (-1, None, 12, 9, 10, None, 100)]
    assert review.client.data_row_values(result) == [[binary_array(23, cells, [(7, -3)])]], result

    sql('CREATE SEQUENCE item_checks')
    sql("CREATE DOMAIN checked_item AS integer NOT NULL CHECK (VALUE>0 AND nextval('item_checks')>0)")
    sql('CREATE TABLE crates(id integer, q checked_item[])')
    sql("INSERT INTO crates VALUES(1,'{1,2}'),(2,'{3,4}')")
    sql("UPDATE crates SET q[1:2]='{5,6}'")
    sql("SELECT currval('item_checks')", rows=[['6']])
    sql('UPDATE crates SET q[1:2]=ARRAY[7,8]')
    sql("SELECT currval('item_checks')", rows=[['10']])
    sql('UPDATE crates SET q[1]=2-id', state='23514')
    sql('UPDATE crates SET q[1]=NULL', state='23502')
    sql('SELECT q FROM crates ORDER BY id', rows=[['{7,8}'], ['{7,8}']])
    # No other variable-length column may mask missing external storage
    # for arrays whose elements use fixed-width storage.
    sql('CREATE TABLE samples(id integer PRIMARY KEY, readings integer[])')
    values = [str(i) for i in range(1, 2049)]
    original = '{' + ','.join(values) + '}'
    sql(f"INSERT INTO samples VALUES(1,'{original}'),(2,'{{1}}')")
    sql('UPDATE samples SET readings[2048]=91 WHERE id=1')
    values[-1] = '91'
    saved = '{' + ','.join(values) + '}'
    sql('UPDATE samples SET readings[2048]=92 WHERE id=2')
    sql('SELECT readings FROM samples WHERE id=1', rows=[[saved]])
    sql('CHECKPOINT')
    sql('UPDATE crates SET q[4]=9 WHERE id=1')
    sql('BEGIN', ready=b'T')
    sql('UPDATE crates SET q[2]=99 WHERE id=1', ready=b'T')
    sql('UPDATE samples SET readings[1:2]=ARRAY[98,99]', ready=b'T')
    if review.server:
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server['sock']
    else:
        sql('ROLLBACK')
    sql('SELECT q FROM crates WHERE id=1', rows=[['{7,8,NULL,9}']])
    sql('SELECT a FROM bins WHERE id=2', rows=[['[-3:3]={-1,NULL,12,9,10,NULL,100}']])
    sql('SELECT readings FROM samples WHERE id=1', rows=[[saved]])
    sql('SELECT readings[1],readings[2047],readings[2048] FROM samples WHERE id=2',
        rows=[['1', None, '92']])
