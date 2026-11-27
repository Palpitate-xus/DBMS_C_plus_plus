#!/usr/bin/env python3
"""Check ordinary UPDATE with independent large text and projected results."""

import select
import socket
from struct import pack
from time import monotonic

from session_setting_functions_protocol_e2e_test import Wire, runner


def exercise(wire):
    body, quoted, label = "abcd" * 16384, "WXYZ" * 16384, "__TOAST__1"
    wire.command('CREATE TEMP TABLE documents(id int PRIMARY KEY, n int, body text NOT NULL, '
                 '"Body" text, label text)', 'CREATE TABLE')
    wire.command("INSERT INTO documents VALUES (1,10,repeat('abcd',16384),repeat('WXYZ',16384),"
                 "'__TOAST__1'),(2,NULL,'',NULL,'')", 'INSERT 0 2')
    wire.query('UPDATE documents SET n=n+1 WHERE id=1 RETURNING OLD.n AS was, NEW.n AS now',
               rows=[('10', '11')], fields=[('was', 23), ('now', 23)], tag='UPDATE 1')
    wire.query('UPDATE documents AS d SET n=n+1 WHERE d.id=1 RETURNING WITH (NEW AS after_row) '
               'after_row."Body" AS quoted', rows=[(quoted,)], fields=[('quoted', 25)], tag='UPDATE 1')

    name = b'update_counter'
    sql = 'UPDATE documents SET n=n+$1 WHERE id=$2 RETURNING OLD.n AS was, NEW.n AS now'
    assert wire.exchange(wire.parse(sql, name=name, oids=(23, 23)) + wire.packet(b'S')) == [
        (b'1', b''), (b'Z', b'I')]
    wire.command('BEGIN', 'BEGIN', b'T')
    wire.command('SAVEPOINT before_counter', 'SAVEPOINT', b'T')
    for delta, before, after in ((2, 12, 14), (3, 14, 17)):
        frames = wire.exchange(wire.bind(name=name, arguments=(str(delta).encode(), b'1'), result_format=1) +
                               wire.describe_portal() + wire.execute() + wire.packet(b'S'))
        assert wire.client.data_row_values(frames) == [[pack('!i', before), pack('!i', after)]]
        assert [(field[0], *field[3:]) for field in wire.client.row_description_fields(frames)] == [
            (b'was', 23, 4, -1, 1), (b'now', 23, 4, -1, 1)]
        assert frames[-2:] == [(b'C', b'UPDATE 1\0'), (b'Z', b'T')]
    wire.command('ROLLBACK TO SAVEPOINT before_counter', 'ROLLBACK', b'T')
    wire.command('COMMIT', 'COMMIT')

    wire.query(f"UPDATE documents SET n=n+1 WHERE body='{body}' RETURNING n",
               rows=[('13',)], fields=[('n', 23)], tag='UPDATE 1')
    wire.query('UPDATE documents SET n=n+1 WHERE id=1 RETURNING *',
               rows=[('1', '14', body, quoted, label)], tag='UPDATE 1',
               fields=[('id', 23), ('n', 23), ('body', 25), ('Body', 25), ('label', 25)])
    wire.query('UPDATE documents SET n=n+1 WHERE id=2 RETURNING n, "Body"',
               rows=[(None, None)], fields=[('n', 23), ('Body', 25)], tag='UPDATE 1')

    wire.command('CREATE TEMP TABLE guarded(id int PRIMARY KEY, n int, body text, '
                 'CHECK (length(body) >= n))', 'CREATE TABLE')
    wire.command("INSERT INTO guarded VALUES (1,0,repeat('abcd',16384))", 'INSERT 0 1')
    wire.query('UPDATE guarded SET n=70000 WHERE id=1', state='23514', tag=None)
    wire.query('UPDATE guarded SET n=65536 WHERE id=1 RETURNING n',
               rows=[('65536',)], fields=[('n', 23)], tag='UPDATE 1')

    wire.query('SELECT id,n,body,"Body",label FROM documents ORDER BY id',
               rows=[('1', '14', body, quoted, label), ('2', None, '', None, '')], tag='SELECT 2',
               fields=[('id', 23), ('n', 23), ('body', 25), ('Body', 25), ('label', 25)])


def exercise_concurrent(writer, waiting):
    writer.command('CREATE TABLE shared_documents(id int PRIMARY KEY, n int, body text)', 'CREATE TABLE')
    writer.command("INSERT INTO shared_documents VALUES (1,10,repeat('abcd',16384))", 'INSERT 0 1')
    writer.command('BEGIN', 'BEGIN', b'T')
    writer.command('UPDATE shared_documents SET n=20 WHERE id=1', 'UPDATE 1', b'T')

    sql = 'UPDATE shared_documents SET n=n+1 WHERE id=$1 AND n=$2 RETURNING OLD.n AS was'
    request = (waiting.parse(sql, oids=(23, 23)) + waiting.bind(arguments=(b'1', b'10')) +
               waiting.describe_portal() + waiting.execute() + waiting.packet(b'S'))
    waiting.sock.sendall(request)
    # Some servers stream Parse/Bind replies before waiting for the row lock.
    # A completed update cannot arrive while the predecessor transaction is active.
    deadline = monotonic() + 0.15
    headers = []
    while select.select([waiting.sock], [], [], max(0, deadline - monotonic()))[0]:
        frame = waiting.client.read_message(waiting.sock)
        assert frame[0] in (b'1', b'2', b'T'), frame
        headers.append(frame)
    writer.command('COMMIT', 'COMMIT')
    waiting.check('recheck the committed successor', headers + waiting.client.read_until_ready(waiting.sock),
                  rows=[], tag='UPDATE 0', fields=[('was', 23)])
    waiting.query('SELECT n,body FROM shared_documents', rows=[('20', 'abcd' * 16384)],
                  fields=[('n', 23), ('body', 25)])


if __name__ == '__main__':
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        wire = Wire(client, server['sock'])
        exercise(wire)
        with socket.create_connection(('127.0.0.1', server['port']), timeout=runner.wire_timeout()) as peer:
            client.startup(peer, 'alice', 'info')
            exercise_concurrent(wire, Wire(client, peer))
    finally:
        runner.stop_ours(server)
    print('[PROJECTED UPDATE TOAST PROTOCOL E2E] passed')
