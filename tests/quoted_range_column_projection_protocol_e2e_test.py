"""Source-bound physical ColumnRefs are fields even with quoted range names."""
import importlib.util
import socket
import struct
import sys
import uuid
from pathlib import Path

from session_setting_functions_protocol_e2e_test import Wire


def check_table_stars(client, sock, schema):
    wire = Wire(client, sock)
    table = schema + '.stars'
    ready = b'T' if '--reference18' in sys.argv else b'I'
    wire.command(f'CREATE TABLE {table}(id int PRIMARY KEY, "*" varchar(4))', 'CREATE TABLE', ready)
    wire.command(f"INSERT INTO {table} VALUES(1,'a b'),(2,NULL)", 'INSERT 0 2', ready)
    oid = int(client.data_row_values(wire.send_statements(f"SELECT '{table}'::regclass::oid"))[0][0])
    sql = (f'SELECT "R".*, CAST(12.30 AS numeric(5,2)) AS price, "R"."*" AS label '
           f'FROM {table} AS "R"')
    fields = [(b'id', oid, 1, 23, 4, -1), (b'*', oid, 2, 1043, -1, 8),
              (b'price', 0, 0, 1700, -1, (5 << 16) + 2 + 4), (b'label', oid, 2, 1043, -1, 8)]
    amount = struct.pack('!6H', 2, 0, 0, 2, 12, 3000)
    for query, row_count in ((sql + ' ORDER BY id', 2), (sql + ' WHERE false', 0)):
        for mode in ('describe', 'simple', 'text', 'binary'):
            binary = int(mode == 'binary')
            if mode == 'describe':
                messages = wire.exchange(wire.parse(query) + wire.packet(b'D', b'S\0') + wire.packet(b'S'))
            elif mode == 'simple':
                messages = wire.send_statements(query)
            else:
                messages = wire.exchange(wire.parse(query) + wire.bind(result_format=binary) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            assert client.row_description_fields(messages) == [(*f, binary) for f in fields], (mode, messages)
            rows = [[struct.pack('!i', i) if binary else str(i).encode(), note,
                     amount if binary else b'12.30', note] for i, note in [(1, b'a b'), (2, None)]]
            assert client.data_row_values(messages) == ([] if mode == 'describe' else rows[:row_count]), messages
            tags = [body for kind, body in messages if kind == b'C']
            assert tags == ([] if mode == 'describe' else [f'SELECT {row_count}\0'.encode()]), messages
            assert all(kind != b'E' for kind, _ in messages) and messages[-1] == (b'Z', ready), messages

    sequence = schema + '.star_calls'
    wire.command(f'CREATE SEQUENCE {sequence}', 'CREATE SEQUENCE', ready)
    sql = f"SELECT m.*, nextval('{sequence}') AS n FROM {table} AS m"
    description = wire.exchange(wire.parse(sql) + wire.packet(b'D', b'S\0') + wire.packet(b'S'))
    assert [kind for kind, _ in description] == [b'1', b't', b'T', b'Z'], description
    assert client.data_row_values(wire.send_statements(f"SELECT nextval('{sequence}')")) == [[b'1']]

    for expr, state in (('* AS x', b'42601'), ('hidden.*', b'42P01')):
        if ready == b'T':
            wire.command('SAVEPOINT star_parse', 'SAVEPOINT', ready)
        messages = wire.exchange(wire.parse(f'SELECT {expr}, m.id FROM {table} AS m') +
                                 wire.packet(b'S'))
        assert [kind for kind, _ in messages] == [b'E', b'Z'], messages
        assert client.diagnostic_fields(messages[0][1])[b'C'] == state, messages
        if ready == b'T':
            wire.command('ROLLBACK TO star_parse', 'ROLLBACK', ready)
            wire.command('RELEASE star_parse', 'RELEASE', ready)


def check_dropped_column_numbers(client, sock, schema, ready):
    wire = Wire(client, sock)
    table = schema + '.orders'
    wire.command(f'CREATE TABLE {table}(id int PRIMARY KEY, old_note varchar(8), qty int DEFAULT 17)',
                 'CREATE TABLE', ready)
    wire.command(f'INSERT INTO {table}(id) VALUES (1)', 'INSERT 0 1', ready)
    oid = int(client.data_row_values(wire.send_statements(f"SELECT '{table}'::regclass::oid"))[0][0])
    wire.command(f"COMMENT ON COLUMN {table}.qty IS 'quantity ordered'", 'COMMENT', ready)
    default_sql = f"SELECT oid FROM pg_catalog.pg_attrdef WHERE adrelid='{table}'::regclass"
    default_oid = client.data_row_values(wire.send_statements(default_sql))
    assert len(default_oid) == 1 and int(default_oid[0][0]) > 0
    wire.command(f'ALTER TABLE {table} DROP COLUMN old_note', 'ALTER TABLE', ready)
    wire.command(f'ALTER TABLE {table} RENAME COLUMN qty TO quantity', 'ALTER TABLE', ready)
    wire.command(f'ALTER TABLE {table} ADD COLUMN old_note text', 'ALTER TABLE', ready)
    wire.query(f"SELECT attnum,attname,atttypid,attisdropped FROM pg_catalog.pg_attribute "
               f"WHERE attrelid='{table}'::regclass AND attnum>0 ORDER BY attnum", ready=ready,
               rows=[('1', 'id', '23', 'f'), ('2', '........pg.dropped.2........', '0', 't'),
                     ('3', 'quantity', '23', 'f'), ('4', 'old_note', '25', 'f')], tag='SELECT 4')
    wire.query(f"SELECT adnum FROM pg_catalog.pg_attrdef WHERE adrelid='{table}'::regclass",
               rows=[('3',)], ready=ready)
    assert client.data_row_values(wire.send_statements(default_sql)) == default_oid
    wire.query(f"SELECT col_description('{table}'::regclass,3)", rows=[('quantity ordered',)], ready=ready)
    sql = f'SELECT o.*, o.quantity+1 AS next FROM {table} AS o'
    for binary in (False, True):
        messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=int(binary)) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b'S'))
        fields = [(b'id', oid, 1, 23, 4), (b'quantity', oid, 3, 23, 4),
                  (b'old_note', oid, 4, 25, -1), (b'next', 0, 0, 23, 4)]
        assert client.row_description_fields(messages) == [(*f, -1, int(binary)) for f in fields], messages
        encode = (lambda i: struct.pack('!i', i)) if binary else (lambda i: str(i).encode())
        assert client.data_row_values(messages) == [[encode(1), encode(17), None, encode(18)]], messages
        assert messages[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', ready)], messages

    single = schema + '.only_note'
    wire.command(f'CREATE TABLE {single}(note text)', 'CREATE TABLE', ready)
    wire.command(f"INSERT INTO {single} VALUES(NULL),(''),('old')", 'INSERT 0 3', ready)
    wire.command(f'ALTER TABLE {single} DROP COLUMN note', 'ALTER TABLE', ready)
    messages = wire.send_statements(f'SELECT * FROM {single}')
    assert client.row_description_fields(messages) == [], messages
    assert client.data_row_values(messages) == [[], [], []], messages
    assert messages[-2:] == [(b'C', b'SELECT 3\0'), (b'Z', ready)], messages
    wire.command(f'ALTER TABLE {single} ADD COLUMN note int DEFAULT 9', 'ALTER TABLE', ready)
    wire.query(f'SELECT note FROM {single}', rows=[('9',)] * 3, tag='SELECT 3', ready=ready)
    wire.query(f"SELECT attnum FROM pg_catalog.pg_attribute WHERE attrelid='{single}'::regclass "
               "AND attname='note'", rows=[('2',)], ready=ready)

    arrays = schema + '.array_orders'
    wire.command(f'CREATE TABLE {arrays}(unused text, ids int[], labels text[])', 'CREATE TABLE', ready)
    wire.command(f"INSERT INTO {arrays} VALUES ('old',ARRAY[1,2],ARRAY['kept'])", 'INSERT 0 1', ready)
    wire.command(f'ALTER TABLE {arrays} DROP COLUMN unused', 'ALTER TABLE', ready)
    wire.command(f'ALTER TABLE {arrays} DROP COLUMN ids', 'ALTER TABLE', ready)
    wire.query(f'SELECT labels FROM {arrays}', rows=[('{kept}',)], ready=ready)
    wire.query(f"SELECT attnum,atttypid FROM pg_catalog.pg_attribute WHERE attrelid='{arrays}'::regclass "
               "AND attname='labels'", rows=[('3', '1009')], ready=ready)


def main():
    root=Path(__file__).resolve().parents[1]
    spec=importlib.util.spec_from_file_location('quoted_range_column_runner',root/'tests/compat/pg_diff_runner.py')
    runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
    client=runner.load_protocol_client();reference='--reference18' in sys.argv;server=None
    if reference:
        host,port,user,database,password=runner._reference_connection_settings()
        sock=socket.create_connection((host,port),timeout=runner.wire_timeout())
        client.startup_reference(sock,user,database,password=password);runner.verify_reference_version(client,sock)
    else:server=runner.start_ours(client);sock=server['sock']
    failures=[];controls=0;schema='range_columns_'+uuid.uuid4().hex[:15];table='"'+schema+'".values_table'
    def query(sql,rows=None,oids=None,headers=None,state=None):
        nonlocal controls
        controls+=1;messages=client.simple_query(sock,sql);actual=runner.decode_wire_result(messages,include_types=True)
        print('QUOTED_RANGE_COLUMN',sql,actual,flush=True)
        if actual[1]!=state or rows is not None and actual[0]!=rows or oids is not None and actual[5]!=oids or headers is not None and actual[3]!=headers:
            failures.append((sql,actual,rows,oids,headers))
        if oids is not None and not actual[1]:
            fields=client.row_description_fields(messages)
            for field,oid in zip(fields,oids):
                if not field[1] or field[3:]!=(oid,4 if oid==23 else -1,-1,0):failures.append(('physical metadata',sql,field))
    def error(sql,state):
        if reference:query('SAVEPOINT quoted_range_error')
        query(sql,state=state)
        if reference:query('ROLLBACK TO quoted_range_error');query('RELEASE quoted_range_error')
    try:
        if reference:query('BEGIN')
        query('CREATE SCHEMA "'+schema+'"')
        check_table_stars(client, sock, schema)
        check_dropped_column_numbers(client, sock, schema, b'T' if reference else b'I')
        query('CREATE TABLE '+table+'(id INT PRIMARY KEY,"q I" TEXT,"a""b" INT,"f(x)" TEXT,"x+y" INT,"01" INT)')
        for populated in (False,True):
            if populated:query('INSERT INTO '+table+" VALUES(1,'',11,'NULL',101,7),(2,NULL,NULL,NULL,NULL,NULL)")
            for alias in ['r','"R"','"r I"','"a""lias"']:
                for target,oids,headers,values in [
                    ('id',[23],['id'],[['1'],['2']]),
                    ('"q I"',[25],['q I'],[[''],[None]]),
                    ('"a""b"',[23],['a"b'],[['11'],[None]]),
                    ('"f(x)"',[25],['f(x)'],[['NULL'],[None]]),
                    ('"x+y"',[23],['x+y'],[['101'],[None]]),
                    ('"01"',[23],['01'],[['7'],[None]])]:
                    query('SELECT '+alias+'.'+target+' FROM '+table+' AS '+alias+' ORDER BY '+alias+'.id',
                          values if populated else [],oids,headers)
                query('SELECT '+alias+'.id AS "out ID",'+alias+'.id AS duplicate_id FROM '+table+' AS '+alias+' ORDER BY '+alias+'.id',
                      [['1','1'],['2','2']] if populated else [],[23,23],['out ID','duplicate_id'])
            error('SELECT values_table.id FROM '+table+' AS "R" WHERE FALSE','42P01')
            error('SELECT "wrong".id FROM '+table+' AS "R" LIMIT 0','42P01')
            error('SELECT "R".missing FROM '+table+' AS "R" WHERE FALSE','42703')
        print('QUOTED_RANGE_COLUMN_COMPLETE',controls,'failures',len(failures),failures,flush=True)
        assert not failures,failures
    finally:
        if reference:
            try:client.simple_query(sock,'ROLLBACK')
            finally:sock.close()
        else:runner.stop_ours(server)


if __name__=='__main__':main()
