#!/usr/bin/env python3
"""A bound SELECT sees its command's rows even when Execute is delayed."""
import socket
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('portal_snapshot')
    client, runner = review.client, review.runner
    w = Wire(client, review.sock)
    other = None
    checks = 0

    def exchange(packet, kinds, *, ready=b'T', rows=(), tags=()):
        nonlocal checks
        frames = w.exchange(packet + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == kinds, frames
        assert frames[-1] == (b'Z', ready), frames
        assert [body for k, body in frames if k == b'C'] == [tag + b'\0' for tag in tags], frames
        assert client.data_row_values(frames) == [[v] for v in rows], (rows, frames)
        checks += 1

    def bind(name, key=b'1'):
        data = b'all\0' + bytes(6) if key is None else (
            b'point\0' + struct.pack('!HHi', 0, 1, len(key)) + key + bytes(2))
        return w.packet(b'B', name + b'\0' + data)

    def run(name):
        return w.packet(b'E', name + b'\0' + bytes(4))

    def fetch(name, *values):
        exchange(run(name), b'D' * len(values) + b'CZ',
                 rows=values, tags=(f'SELECT {len(values)}'.encode(),))

    try:
        w.command('CREATE TABLE snap_rows(id int PRIMARY KEY, txt text)', 'CREATE TABLE')
        w.command("INSERT INTO snap_rows VALUES (1,'one'),(2,'two')", 'INSERT 0 2')
        exchange(w.parse('SELECT txt FROM snap_rows WHERE id=$1', b'point', (23,)) +
                 w.parse('SELECT txt FROM snap_rows ORDER BY id', b'all'), b'11Z', ready=b'I')

        # The second update creates a combo command ID for an earlier insert.
        for isolation in ('READ COMMITTED', 'REPEATABLE READ'):
            w.command('BEGIN ISOLATION LEVEL ' + isolation, 'BEGIN', b'T')
            exchange(bind(b'old') + bind(b'absent', b'3') + bind(b'original', None), b'222Z')
            w.command("UPDATE snap_rows SET txt='first' WHERE id=1", 'UPDATE 1', b'T')
            w.command("INSERT INTO snap_rows VALUES (3,'three')", 'INSERT 0 1', b'T')
            exchange(bind(b'middle') + bind(b'new', b'3') + bind(b'previous', None), b'222Z')
            w.command("UPDATE snap_rows SET txt='last' WHERE id=1", 'UPDATE 1', b'T')
            w.command('DELETE FROM snap_rows WHERE id=3', 'DELETE 1', b'T')
            w.command('DELETE FROM snap_rows WHERE id=2', 'DELETE 1', b'T')
            fetch(b'new', b'three')
            fetch(b'old', b'one')
            fetch(b'middle', b'first')
            fetch(b'absent')
            fetch(b'previous', b'first', b'two', b'three')
            fetch(b'original', b'one', b'two')
            w.query('SELECT txt FROM snap_rows ORDER BY id', rows=[('last',)], ready=b'T')
            w.command('ROLLBACK', 'ROLLBACK')

        w.command('CREATE SCHEMA shadow', 'CREATE SCHEMA')
        w.command('CREATE TABLE shadow.snap_rows(id integer PRIMARY KEY, txt text)', 'CREATE TABLE')
        w.command("INSERT INTO shadow.snap_rows VALUES (1,'another')", 'INSERT 0 1')
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(bind(b'public_table'), b'2Z')
        w.command('SET search_path=shadow,public', 'SET', b'T')
        exchange(bind(b'other_table'), b'2Z')
        fetch(b'public_table', b'one')
        w.query('SELECT txt FROM snap_rows WHERE id=1', rows=[('another',)], ready=b'T')
        w.command('RESET search_path', 'RESET', b'T')
        fetch(b'other_table', b'another')
        w.command('ROLLBACK', 'ROLLBACK')

        if review.server:
            other = socket.create_connection(('127.0.0.1', review.server['port']), timeout=runner.wire_timeout())
            client.startup(other, 'alice', 'info')
        else:
            host, port, user, database, password = runner._reference_connection_settings()
            other = socket.create_connection((host, port), timeout=runner.wire_timeout())
            client.startup_reference(other, user, database, password)
        writer = Wire(client, other)
        w.command('BEGIN ISOLATION LEVEL READ COMMITTED', 'BEGIN', b'T')
        exchange(bind(b'before'), b'2Z')
        writer.command('BEGIN', 'BEGIN', b'T')
        writer.command("UPDATE snap_rows SET txt='changed' WHERE id=1", 'UPDATE 1', b'T')
        exchange(bind(b'during'), b'2Z')
        writer.command('COMMIT', 'COMMIT')
        exchange(bind(b'after'), b'2Z')
        writer.command('DELETE FROM snap_rows WHERE id=1', 'DELETE 1')
        exchange(bind(b'gone'), b'2Z')
        fetch(b'after', b'changed')
        fetch(b'before', b'one')
        fetch(b'gone')
        fetch(b'during', b'one')
        w.query('SELECT txt FROM snap_rows ORDER BY id', rows=[('two',)], ready=b'T')
        w.command('COMMIT', 'COMMIT')
        # The committed DELETE survives recovery. The pending UPDATE and
        # the suspended portal belong to the interrupted transaction.
        other.close()
        other = None
        w.command('BEGIN', 'BEGIN', b'T')
        exchange(bind(b'interrupted', b'2'), b'2Z')
        w.command("UPDATE snap_rows SET txt='pending' WHERE id=2", 'UPDATE 1', b'T')
        exchange(w.packet(b'E', b'interrupted\0' + struct.pack('!I', 1)), b'DsZ', rows=(b'two',))
        if review.server:
            runner.restart_ours_after_crash(review.server, client)
            w = Wire(client, review.server['sock'])
        else:
            w.command('ROLLBACK', 'ROLLBACK')
        w.query('SELECT id,txt FROM snap_rows ORDER BY id', rows=[('2', 'two')])
        frames = w.exchange(run(b'interrupted') + w.packet(b'S'))
        assert [k for k, _ in frames] == [b'E', b'Z'], frames
        assert client.diagnostic_fields(frames[0][1])[b'C'] == b'34000', frames
        assert frames[-1] == (b'Z', b'I'), frames
        checks += 1
        w.command('DROP TABLE snap_rows', 'DROP TABLE')
    finally:
        if other is not None:
            other.close()
        review.close()
    print(f'Portal snapshot checks passed ({checks} exchanges).')


if __name__ == '__main__':
    main()
