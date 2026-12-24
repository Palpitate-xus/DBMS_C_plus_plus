#!/usr/bin/env python3
"""Compare wal_compression settings with PG and replay mixed-format heap records."""
import socket

from compat.numeric_type_review import Review


def check(review):
    client = review.client

    def sql(statement, expected=None, state=None, sock=None):
        result = review.runner.decode_wire_result(client.simple_query(sock or review.sock, statement))
        assert result[1] == state, (statement[:100], result[1:3])
        if expected is not None:
            assert result[0] == expected, (statement[:100], result[0][:2], expected[:2])
        return result[0]

    show = 'SHOW wal_compression'
    off, on = [['off']], [['pglz']]
    sql(show, off)
    review.describe(show, [25])
    assert not review.failures
    for value in ('on', '1', 'yes', 'true', "'PgLz'"):
        sql('SET wal_compression TO ' + value)
        sql(show, on)
    sql("SELECT current_setting('wal_compression')", on)
    sql("SELECT setting FROM pg_settings WHERE name = 'wal_compression'", on)
    sql("SET wal_compression = 'invalid'", state='22023')
    sql('BEGIN')
    sql('SET LOCAL wal_compression = off')
    sql('SAVEPOINT a')
    sql("SELECT set_config('wal_compression','on',false)", on)
    sql('ROLLBACK TO SAVEPOINT a')
    sql(show, off)
    sql('RELEASE SAVEPOINT a')
    sql('COMMIT')
    sql(show, on)
    sql('BEGIN')
    sql('RESET wal_compression')
    sql(show, off)
    sql('ROLLBACK')
    sql(show, on)
    sql('CREATE ROLE wal_reader')
    sql('SET ROLE wal_reader')
    sql(show, on)
    sql('SET wal_compression = off', state='42501')
    sql("SELECT set_config('wal_compression','off',false)", state='42501')
    sql('RESET ROLE')
    sql('RESET ALL')
    sql(show, off)
    sql('SET wal_compression = on')
    sql('DISCARD ALL')
    sql(show, off)
    if review.server:
        with socket.create_connection(('127.0.0.1', review.server['port']),
                                      timeout=review.runner.wire_timeout()) as peer:
            client.startup(peer, 'alice', 'info', startup_parameters={'options': '-c wal_compression=on'})
            sql(show, on, sock=peer)
            sql('SET wal_compression = off', sock=peer)
            sql(show, off, sock=peer)
            sql('RESET wal_compression', sock=peer)
            sql(show, on, sock=peer)
            sql(show, off)
            sql("ALTER SYSTEM SET wal_compression = 'pglz'")
            sql(show, off)
            sql('SELECT pg_reload_conf()', [['t']])
            sql(show, on)
            sql('ALTER SYSTEM SET wal_compression = off')
            sql('SELECT pg_reload_conf()', [['t']])
            sql(show, off)
            sql(show, on, sock=peer)

    def position():
        high, low = sql('SELECT pg_current_wal_insert_lsn()')[0][0].split('/')
        return int(high, 16) << 32 | int(low, 16)

    rows = [[str(i), 'repeat' * 40] for i in range(80)]
    sizes = []
    for table, method in [('plain', 'off'), ('small', 'pglz')]:
        sql(f'CREATE TABLE {table}(id int, body text)')
        sql('SET wal_compression = ' + method)
        start = position()
        sql(f'INSERT INTO {table} VALUES ' + ','.join(f"({i},'{s}')" for i, s in rows))
        sizes.append(position() - start)
        sql(f'SELECT * FROM {table} ORDER BY id', rows)
    if review.server:
        assert 0 < sizes[1] < sizes[0] // 2, sizes
    sql("UPDATE small SET body = 'changed' WHERE id = 1")
    sql('DELETE FROM small WHERE id = 0')
    sql('SET wal_compression = off')
    sql("INSERT INTO small VALUES (80, 'tail')")
    sql('SET wal_compression = on')
    sql('BEGIN')
    sql("UPDATE small SET body = 'lost' WHERE id = 1")
    sql('DELETE FROM small WHERE id = 2')
    sql("INSERT INTO small VALUES (81, 'lost')")
    if review.server:
        review.runner.restart_ours_after_crash(review.server, client)
        review.sock = review.server['sock']
        sql(show, off)
    else:
        sql('ROLLBACK')
    sql('SELECT * FROM plain ORDER BY id', rows)
    sql('SELECT * FROM small ORDER BY id', [['1', 'changed']] + rows[2:] + [['80', 'tail']])


if __name__ == '__main__':
    test = Review('WAL_COMPRESSION')
    try:
        check(test)
        print('WAL compression controls passed')
    finally:
        test.close()
