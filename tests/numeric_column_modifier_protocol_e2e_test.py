"""Declared numeric modifiers govern storage, arrays and wire metadata."""
import importlib.util
import socket
import struct
import sys
from pathlib import Path

from session_setting_functions_protocol_e2e_test import Wire


def check_cast_results(client, sock):
    wire = Wire(client, sock)
    sql = ("SELECT id, CAST(v AS decimal(6,3)) AS price, "
           "456::numeric(3,-1) AS tens, CAST(NULL AS numeric(2,4)) AS discount "
           "FROM numeric_modifier_rows WHERE id=")
    table_oid = int(client.data_row_values(wire.send_statements(
        "SELECT 'numeric_modifier_rows'::regclass::oid"))[0][0])
    fields = [(b'id', table_oid, 1, 23, 4, -1),
              (b'price', 0, 0, 1700, -1, (6 << 16) + 3 + 4),
              (b'tens', 0, 0, 1700, -1, (3 << 16) + 2047 + 4),
              (b'discount', 0, 0, 1700, -1, (2 << 16) + 4 + 4)]
    text_row = [b'1', b'12.350', b'460', None]
    binary_row = [struct.pack('!i', 1), struct.pack('!6H', 2, 0, 0, 3, 12, 3500),
                  struct.pack('!5H', 1, 0, 0, 0, 460), None]
    for row_id, rows in ((1, 1), (0, 0)):
        query = sql + str(row_id)
        for mode in ('simple', 'describe', 'text', 'binary'):
            binary = int(mode == 'binary')
            if mode == 'simple':
                messages = wire.send_statements(query)
            elif mode == 'describe':
                messages = wire.exchange(wire.parse(query) + wire.packet(b'D', b'S\0') +
                                         wire.packet(b'S'))
            else:
                messages = wire.exchange(wire.parse(query) + wire.bind(result_format=binary) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            assert client.row_description_fields(messages) == [
                (*field, binary) for field in fields], (query, mode, messages)
            expected = [] if mode == 'describe' else [binary_row if binary else text_row] * rows
            assert client.data_row_values(messages) == expected, (query, mode, messages)
            assert all(kind != b'E' for kind, _ in messages), (query, mode, messages)
            tags = [value for kind, value in messages if kind == b'C']
            assert tags == ([] if mode == 'describe' else [f'SELECT {rows}\0'.encode()])

    # A star occupies one output slot per visible column before the cast.
    statement = 'SELECT t.*, v::numeric(6,3) AS price FROM numeric_modifier_rows t'
    messages = wire.exchange(wire.parse(statement) + wire.packet(b'D', b'S\0') + wire.packet(b'S'))
    expanded = client.row_description_fields(messages)
    assert [f[0] for f in expanded] == [b'id', b'v', b'n', b's', b'a', b'u', b'price'], messages
    assert expanded[-1] == (*fields[1], 0), messages


def main():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location('numeric_column_runner', root / 'tests/compat/pg_diff_runner.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password=password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    failures = []
    checked = 0

    def check(sql, rows=None, oids=None, state=None, modifiers=None, tag=None):
        nonlocal checked
        checked += 1
        if reference and state:
            assert runner.decode_wire_result(client.simple_query(sock, 'SAVEPOINT numeric_error'))[1] is None
        messages = client.simple_query(sock, sql)
        result = runner.decode_wire_result(messages, include_types=True)
        valid = result[1] == state
        if rows is not None:
            valid = valid and result[0] == rows and result[4] == (tag or 'SELECT ' + str(len(rows)))
        if oids is not None:
            valid = valid and result[5] == oids
        if modifiers is not None:
            actual = [field[5] for field in client.row_description_fields(messages)]
            valid = valid and actual == modifiers
            print('NUMERIC_MODIFIERS', actual, 'expected', modifiers, flush=True)
        if state:
            valid = valid and result[0] == [] and result[4] is None
        print('NUMERIC_COLUMN', sql, result, 'pass=', valid, flush=True)
        if not valid:
            failures.append((sql, result, rows, oids, state, modifiers))
        if reference and state:
            assert runner.decode_wire_result(client.simple_query(sock, 'ROLLBACK TO numeric_error'))[1] is None
            assert runner.decode_wire_result(client.simple_query(sock, 'RELEASE numeric_error'))[1] is None

    try:
        if reference:
            check('BEGIN')
        check('CREATE TABLE numeric_modifier_rows(id INT PRIMARY KEY,v NUMERIC(5,2),n NUMERIC(3,-2),s NUMERIC(2,4),a NUMERIC(4,1)[],u NUMERIC)')
        check("INSERT INTO numeric_modifier_rows VALUES(1,12.345,12345,0.001234,'{12.35,NULL,-12.35}',12)")
        check_cast_results(client, sock)
        check('SELECT v,n,s,a,u FROM numeric_modifier_rows', [['12.35','12300','0.0012','{12.4,NULL,-12.4}','12']], [1700,1700,1700,1231,1700], modifiers=[(5<<16)+2+4,(3<<16)+2046+4,(2<<16)+4+4,(4<<16)+1+4,-1])
        check("UPDATE numeric_modifier_rows SET v=10,n=-12345,s=0.00125,a='{1.25,NULL}' WHERE id=1")
        check('SELECT v,n,s,a FROM numeric_modifier_rows', [['10.00','-12300','0.0013','{1.3,NULL}']], [1700,1700,1700,1231])
        check('INSERT INTO numeric_modifier_rows(id,v) SELECT 2,20')
        check('SELECT (SELECT sum(v) FROM numeric_modifier_rows)', [['30.00']], [1700])
        check('CREATE TABLE numeric_modifier_copy(LIKE numeric_modifier_rows)')
        check('INSERT INTO numeric_modifier_copy(id,v) VALUES(1,7) RETURNING v', [['7.00']], [1700], tag='INSERT 0 1')
        check('CREATE SEQUENCE numeric_modifier_effects')
        check("SELECT nextval('numeric_modifier_effects')", [['1']], [20])
        check("INSERT INTO numeric_modifier_rows(id,v) VALUES(nextval('numeric_modifier_effects'),'1000')", state='22003')
        check("SELECT currval('numeric_modifier_effects')", [['1']], [20])
        check("UPDATE numeric_modifier_rows SET v='1000' WHERE false", state='22003')
        check("INSERT INTO numeric_modifier_rows(id,a) VALUES(3,'{1000}')", state='22003')
        check('SELECT id FROM numeric_modifier_rows ORDER BY id', [['1'],['2']], [23])
        check('ALTER TABLE numeric_modifier_rows ALTER COLUMN v TYPE NUMERIC(6,3)')
        check('SELECT v FROM numeric_modifier_rows ORDER BY id', [['10.000'],['20.000']], [1700], modifiers=[(6<<16)+3+4])
        check('ALTER TABLE numeric_modifier_rows RENAME COLUMN v TO "x=y"')
        check('SELECT "x=y" FROM numeric_modifier_rows WHERE id=1', [['10.000']], [1700], modifiers=[(6<<16)+3+4])
        check('INSERT INTO numeric_modifier_rows(id,"x=y",n,s,a,u) VALUES(4,NULL,NULL,NULL,NULL,NULL)')
        check('SELECT "x=y",n,s,a,u FROM numeric_modifier_rows WHERE id=4', [[None,None,None,None,None]], [1700,1700,1700,1231,1700])
        check('INSERT INTO numeric_modifier_rows(id,a) VALUES(5,ARRAY[[1.25,NULL],[2.55,-1.25]])')
        check('SELECT a FROM numeric_modifier_rows WHERE id=5', [['{{1.3,NULL},{2.6,-1.3}}']], [1231], modifiers=[(4<<16)+1+4])
        check('SELECT "x=y",n,s,a FROM numeric_modifier_rows WHERE false', [], [1700,1700,1700,1231], modifiers=[(6<<16)+3+4,(3<<16)+2046+4,(2<<16)+4+4,(4<<16)+1+4])
        print('NUMERIC_COLUMN_COMPLETE', checked, 'FAILED', len(failures), failures, flush=True)
        assert not failures, failures
    finally:
        if reference:
            try:
                client.simple_query(sock, 'ROLLBACK')
            finally:
                sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
