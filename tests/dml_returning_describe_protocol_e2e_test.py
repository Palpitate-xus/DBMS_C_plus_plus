#!/usr/bin/env python3
"""Check statement and portal descriptors against actual joined writes."""
from struct import pack

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def verify(w):
    w.command('CREATE TABLE describe_orders(id int,qty int,note varchar(12))', 'CREATE TABLE')
    w.command('CREATE TABLE describe_edits(id int,d int)', 'CREATE TABLE')
    w.command("INSERT INTO describe_orders VALUES(1,10,'abc')", 'INSERT 0 1')
    w.command('INSERT INTO describe_edits VALUES(1,3)', 'INSERT 0 1')
    w.command('CREATE SEQUENCE describe_ticks', 'CREATE SEQUENCE')
    w.query("SELECT nextval('describe_ticks')", rows=[('1',)], fields=[('nextval', 20)], tag='SELECT 1')
    rels = w.send_statements(
        "SELECT relname,oid FROM pg_catalog.pg_class WHERE relname IN ('describe_orders','describe_edits')")
    owners = {name: int(oid) for name, oid in w.client.data_row_values(rels)}
    t, s = owners[b'describe_orders'], owners[b'describe_edits']
    update = ('WITH e AS (SELECT * FROM describe_edits) '
              'UPDATE describe_orders t SET qty=t.qty+e.d FROM e WHERE t.id=e.id')
    returning = (" RETURNING t.note,e.d AS change,(SELECT t.qty) AS now,"
                 "nextval('describe_ticks') AS ticket")
    w.command('PREPARE saved_describe(int) AS '+update+' AND e.id=$1'+returning, 'PREPARE')
    w.command('BEGIN', 'BEGIN', b'T')
    name, portal = b'write', b'bound'
    packet = w.packet
    expected = [(b'note', t, 3, 1043, -1, 16), (b'change', s, 2, 23, 4, -1),
                (b'now', 0, 0, 23, 4, -1), (b'ticket', 0, 0, 20, 8, -1)]
    formats = (0, 1, 0, 1)
    describe = packet(b'D', b'P'+portal+b'\0')

    # Describe the SQL EXECUTE wrapper. Its output belongs to the prepared UPDATE.
    messages = w.exchange(w.parse('EXECUTE saved_describe(1)', name) +
                          packet(b'D', b'S'+name+b'\0') + packet(b'S'))
    assert [k for k, _ in messages] == [b'1', b't', b'T', b'Z'], messages
    assert w.client.row_description_fields(messages) == [(*field, 0) for field in expected]
    bind = portal+b'\0'+name+b'\0'+pack('!HHH', 0, 0, len(formats))+pack('!4H', *formats)
    messages = w.exchange(packet(b'B', bind) + describe + describe + packet(b'S'))
    assert [k for k, _ in messages] == [b'2', b'T', b'T', b'Z'], messages
    for row in messages[1:3]:
        assert w.client.row_description_fields([row]) == [(*field, fmt) for field, fmt in zip(expected, formats)]
    w.query('SELECT qty FROM describe_orders', rows=[('10',)], fields=[('qty', 23)], tag='SELECT 1', ready=b'T')
    w.query("SELECT currval('describe_ticks')", rows=[('1',)], fields=[('currval', 20)], tag='SELECT 1', ready=b'T')

    messages = w.exchange(packet(b'E', portal+b'\0'+pack('!I', 0)) + packet(b'S'))
    assert [k for k, _ in messages] == [b'D', b'C', b'Z'], messages
    assert w.client.data_row_values(messages) == [[b'abc', pack('!i', 3), b'13', pack('!q', 2)]]
    assert messages[-2:] == [(b'C', b'UPDATE 1\0'), (b'Z', b'T')]
    w.command('ROLLBACK', 'ROLLBACK')
    w.query('SELECT qty FROM describe_orders', rows=[('10',)], fields=[('qty', 23)], tag='SELECT 1')

    w.command('INSERT INTO describe_edits VALUES(2,7)', 'INSERT 0 1')
    multiple = update+' RETURNING (SELECT d FROM describe_edits) AS correction'
    messages = w.exchange(w.parse(multiple, b'multi') + w.bind(b'multi') +
                          w.describe_portal() + w.execute() + packet(b'S'))
    assert [k for k, _ in messages] == [b'1', b'2', b'T', b'E', b'Z'], messages
    assert w.client.row_description_fields(messages) == [(b'correction', 0, 0, 23, 4, -1, 0)]
    w.check('multiple rows in scalar query', messages, state='21000', tag=None)
    w.query('SELECT qty FROM describe_orders', rows=[('10',)], fields=[('qty', 23)], tag='SELECT 1')

    # RETURNING inside a CTE does not give the outer DELETE any result columns.
    sql = ('WITH changed AS (DELETE FROM describe_edits RETURNING id) '
           'DELETE FROM describe_orders WHERE FALSE')
    messages = w.exchange(w.parse(sql) + w.bind() + w.describe_portal() + packet(b'S'))
    assert messages == [(b'1', b''), (b'2', b''), (b'n', b''), (b'Z', b'I')], messages
    w.query('SELECT d FROM describe_edits ORDER BY id', rows=[('3',), ('7',)],
            fields=[('d', 23)], tag='SELECT 2')


if __name__ == '__main__':
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        verify(Wire(client, server['sock']))
    finally:
        runner.stop_ours(server)
    print('[DML RETURNING DESCRIBE] statement, portal, mixed binary formats and effects passed')
