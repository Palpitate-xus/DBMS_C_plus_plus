#!/usr/bin/env python3
"""Check COPY page batching, recovery and statement atomicity against PostgreSQL."""
from pathlib import Path
import socket
import struct
import tempfile

from compat.numeric_type_review import Review
from copy_protocol_e2e_test import begin_copy, command_tags, state


def heap_writes(server, start, end, table):
    """Count physical before/after images for the fresh test database."""
    assert 0 <= start < end < 16 * 1024 * 1024
    path = Path(server['dir']) / 'info' / 'pg_wal' / '000000010000000000000000'
    with path.open('rb') as f:
        f.seek(start)
        records = f.read(end - start)
    assert len(records) == end - start
    pos = 0
    before, after = [], []
    while pos < len(records):
        _, size, info, _, _ = struct.unpack_from('=QIIQI', records, pos)
        assert size >= 28 and size % 8 == 0 and pos + size <= len(records)
        if info in (0x0a10, 0x0a11):
            length, = struct.unpack_from('=I', records, pos + 28)
            if records[pos + 32:pos + 32 + length] == table.encode():
                block, = struct.unpack_from('=I', records, pos + 32 + length)
                (before if info == 0x0a10 else after).append(block)
        pos += size
    return before, after


def run(test):
    client = test.client

    def command(sql, rows=None, sock=None):
        result = test.runner.decode_wire_result(client.simple_query(sock or test.sock, sql))
        assert result[1] is None, (sql, result[1:3])
        if rows is not None:
            assert result[0] == rows, (sql, len(result[0]), len(rows), result[0][:1])
        return result[0]

    def lsn():
        hi, lo = command('SELECT pg_current_wal_insert_lsn()')[0][0].split('/')
        return int(hi, 16) << 32 | int(lo, 16)

    def load(table, rows, error=None, options='', accepted=None, ready=b'I'):
        begin_copy(client, test.sock, 'COPY ' + table + ' FROM STDIN ' + options, columns=2)
        text = ''.join(key + '\t' + (body if body is not None else r'\N') + '\n'
                       for key, body in rows).encode()
        frames = [client.typed(b'd', text[i:i + 373]) for i in range(0, len(text), 373)]
        test.sock.sendall(b''.join(frames) + client.typed(b'c', b''))
        messages = client.read_until_ready(test.sock)
        assert messages[-1] == (b'Z', ready), messages[-2:]
        assert state(messages) == error, messages[-3:]
        count = len(rows) if accepted is None else accepted
        assert command_tags(messages) == ([] if error else [f'COPY {count}'.encode()]), messages[-3:]

    command('CREATE TABLE copy_pages(id integer NOT NULL, body text)')
    rows = [[str(i), None if i % 11 == 0 else ('abc' * (1 + i % 70))] for i in range(1250)]
    select = 'SELECT * FROM copy_pages ORDER BY id'
    start = lsn()
    load('copy_pages', rows)
    end = lsn()
    if test.server:
        before, after = heap_writes(test.server, start, end, 'copy_pages')
        assert 1 < len(before) < 60 and set(before) == set(after), (before, after)
        # Shorter rows may reuse a page after a longer row needed another.
        assert len(before) == len(set(before)) and len(after) <= 2 * len(before), (before, after)
        print('heap images', len(before), len(after), 'WAL bytes', end - start)
    command(select, rows)

    # Fixed-width inputs fit in one batch. No page should be written twice.
    command('CREATE TABLE copy_ranges(id int, body text)')
    fixed = [[str(i), 'fixed'] for i in range(1200)]
    start = lsn()
    load('copy_ranges', fixed, options='WHERE id < 512', accepted=512)
    end = lsn()
    if test.server:
        before, after = heap_writes(test.server, start, end, 'copy_ranges')
        assert 1 < len(before) < 8 and before == after and len(set(after)) == len(after), (before, after)
    command('SELECT * FROM copy_ranges ORDER BY id', fixed[:512])

    command('CREATE TABLE copy_packets(id int, body text)')
    start = lsn()
    query = b'COPY copy_packets FROM STDIN WITH (FORMAT binary)'
    test.sock.sendall(client.typed(b'Q', query + bytes(1)))
    assert client.read_message(test.sock) == (b'G', struct.pack('!bhhh', 1, 2, 1, 1))
    data = b'PGCOPY\n\xff\r\n' + bytes(9) + b''.join(
        struct.pack('!hiii', 2, 4, i, 5) + b'fixed' for i in range(len(fixed))) + b'\xff\xff'
    test.sock.sendall(b''.join(client.typed(b'd', data[i:i+87]) for i in range(0, len(data), 87))
                      + client.typed(b'c', b''))
    reply = client.read_until_ready(test.sock)
    assert command_tags(reply) == [b'COPY 1200'] and reply[-1] == (b'Z', b'I'), reply[-3:]
    end = lsn()
    if test.server:
        before, after = heap_writes(test.server, start, end, 'copy_packets')
        assert 1 < len(before) < 12 and len(after) <= len(before) + 1, (before, after)
    command('SELECT * FROM copy_packets ORDER BY id', fixed)
    if test.server:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'rows.csv'
            path.write_text(''.join(i + ',' + body + '\n' for i, body in fixed))
            command('CREATE TABLE copy_disk(id int, body text)')
            start = lsn()
            command(f"COPY copy_disk FROM '{path}' WITH (FORMAT csv)")
            before, after = heap_writes(test.server, start, lsn(), 'copy_disk')
            assert 1 < len(before) < 12 and len(after) <= len(before) + 1, (before, after)
            command('SELECT * FROM copy_disk ORDER BY id', fixed)

    command('CREATE TABLE copy_inventory(id integer PRIMARY KEY, body text)')
    inventory = 'SELECT * FROM copy_inventory ORDER BY id'
    start = lsn()
    load('copy_inventory', fixed[:512])
    end = lsn()
    if test.server:
        before, after = heap_writes(test.server, start, end, 'copy_inventory')
        assert 1 < len(before) < 8 and before == after and len(set(after)) == len(after), (before, after)
    command(inventory, fixed[:512])
    for key in (0, 125, 302, 511):
        command(f'SELECT * FROM copy_inventory WHERE id = {key}', [fixed[key]])

    # Input errors in this batch precede index conflicts. A completed
    # batch must report its conflict before conversion of the next one.
    new = [[str(i), 'new'] for i in range(1000, 2000)]
    for conflict in ([['0', 'old']], [['600', 'a'], ['+0600', 'b']]):
        load('copy_inventory', conflict + [['bad', 'invalid']], '22P02')
        load('copy_inventory', conflict + [[r'\N', 'null']], '23502')
        load('copy_inventory', conflict, '23505')
    load('copy_inventory', [['0', 'old']] + new[:999] + [['bad', 'invalid']], '23505')
    command(inventory, fixed[:512])

    for kind, low, high in (('smallint', -32768, 32767), ('bigint', -2**63, 2**63-1)):
        table = 'copy_' + kind
        command(f'CREATE TABLE {table}(id {kind}, body text, PRIMARY KEY(id))')
        limits = [[str(low), 'min'], ['0', None], [str(high), 'max']]
        load(table, limits[::-1])
        load(table, [['-0', 'also zero']], '23505')
        command(f'SELECT * FROM {table} ORDER BY id', limits)

    # The wire format and column order cannot change the physical key.
    command('CREATE TABLE copy_key_packets(body text, id int PRIMARY KEY)')
    query = b'COPY copy_key_packets(id,body) FROM STDIN WITH (FORMAT binary)'
    for duplicate in (False, True):
        test.sock.sendall(client.typed(b'Q', query + bytes(1)))
        assert client.read_message(test.sock) == (b'G', struct.pack('!bhhh', 1, 2, 1, 1))
        test.sock.sendall(b''.join(client.typed(b'd', data[i:i+91]) for i in range(0, len(data), 91))
                          + client.typed(b'c', b''))
        reply = client.read_until_ready(test.sock)
        assert reply[-1] == (b'Z', b'I'), reply[-3:]
        assert state(reply) == ('23505' if duplicate else None), reply[-3:]
        assert command_tags(reply) == ([] if duplicate else [b'COPY 1200']), reply[-3:]
        command('SELECT id,body FROM copy_key_packets ORDER BY id', fixed)

    command('CREATE TABLE copy_key_file(id integer PRIMARY KEY, body text)')
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / 'stock.csv'
        path.write_text(''.join(i + ',' + text + '\n' for i, text in fixed))
        command(f"COPY copy_key_file FROM '{path}' WITH (FORMAT csv) WHERE id >= 900")
    command('SELECT * FROM copy_key_file ORDER BY id', fixed[900:])
    load('copy_key_file', [['901', 'duplicate']], '23505')

    # The failing row follows a full batch and the unflushed suffix.
    command('BEGIN')
    command('SAVEPOINT load_start')
    load('copy_pages', rows + [['bad', 'error']], '22P02', ready=b'E')
    command('ROLLBACK TO load_start')
    command(select, rows)
    load('copy_pages', rows, ready=b'T')
    command('ROLLBACK TO load_start')
    command('COMMIT')
    command(select, rows)

    command('SET wal_compression = pglz')
    more = [['1250', 'before'], ['1251', '__TOAST__1'], ['1252', None],
            ['1253', 'z' * 5000], ['1254', 'after']]
    load('copy_pages', more[:2] + [['bad', 'reject']] + more[2:],
         options='WITH (ON_ERROR ignore)', accepted=len(more))
    command(select, rows + more)
    command('CREATE TABLE copy_keys(id integer PRIMARY KEY, body text)')
    load('copy_keys', [['3', 'a'], ['3', 'b']], '23505')
    command('SELECT * FROM copy_keys', [])
    load('copy_keys', [['3', 'c']])
    command('SELECT * FROM copy_keys WHERE id = 3', [['3', 'c']])

    command('CREATE TABLE copy_sparse(id integer, body text) WITH (fillfactor=55)')
    # Retain the full log, including rolled-back imports. Recovery must
    # handle repeated images of the same table before any checkpoint.
    load('copy_sparse', rows)
    command('BEGIN')
    load('copy_pages', rows, ready=b'T')
    load('copy_inventory', new[:173], ready=b'T')
    # Another transaction may reuse the last page of the pending import.
    # Its committed row must survive undo of the importing transaction.
    if test.server:
        host, port = '127.0.0.1', test.server['port']
    else:
        host, port, user, database, password = test.runner._reference_connection_settings()
    with socket.create_connection((host, port), timeout=test.runner.wire_timeout()) as peer:
        if test.server:
            client.startup(peer, 'alice', 'info')
        else:
            client.startup_reference(peer, user, database, password)
        command(select, rows + more, peer)
        command(inventory, fixed[:512], peer)
        command("INSERT INTO copy_inventory VALUES (3000, 'other')", sock=peer)
        command("INSERT INTO copy_pages VALUES (2000, 'other')", sock=peer)
    if test.server:
        test.runner.restart_ours_after_crash(test.server, client)
        test.sock = test.server['sock']
    else:
        command('ROLLBACK')
    command(select, rows + more + [['2000', 'other']])
    command('SELECT * FROM copy_sparse ORDER BY id', rows)
    command('SELECT * FROM copy_packets ORDER BY id', fixed)
    command('SELECT * FROM copy_ranges ORDER BY id', fixed[:512])
    command('SELECT * FROM copy_keys', [['3', 'c']])
    command('SELECT id,body FROM copy_key_packets ORDER BY id', fixed)
    command('SELECT * FROM copy_key_file ORDER BY id', fixed[900:])
    command(inventory, fixed[:512] + [['3000', 'other']])
    command('SELECT * FROM copy_inventory WHERE id = 3000', [['3000', 'other']])

    # A duplicate in the middle of a page must undo the suffix as well
    # as earlier pages. Check both preserved keys and reuse after rollback.
    command('BEGIN')
    command("INSERT INTO copy_inventory VALUES (850,'keep')")
    command('SAVEPOINT keys')
    peer_row = [['3000', 'other']]
    saved = fixed[:512] + [['850', 'keep']]
    for failed in (new[:173] + [['850', 'duplicate']] + new[173:402],
                   new + new[300:338], new[:7] + [['1001', 'x' * 5000]],
                   [['1003', 'x' * 5000]] + new[:8]):
        load('copy_inventory', failed, '23505', ready=b'E')
        command('ROLLBACK TO keys')
        command(inventory, saved + peer_row)
        command('SELECT * FROM copy_inventory WHERE id = 850', [['850', 'keep']])
    load('copy_inventory', new, ready=b'T')
    command(inventory, saved + new + peer_row)
    command('ROLLBACK')
    command(inventory, fixed[:512] + peer_row)

    # Also recover committed keys on both sides of a checkpoint.
    command('CHECKPOINT')
    load('copy_inventory', new)
    if test.server:
        test.runner.restart_ours_after_crash(test.server, client)
        test.sock = test.server['sock']
    command(inventory, fixed[:512] + new + peer_row)
    for expected in (fixed[0], new[0], new[-1], peer_row[0]):
        command(f'SELECT * FROM copy_inventory WHERE id = {expected[0]}', [expected])


if __name__ == '__main__':
    check = Review('COPY_HEAP_BATCH')
    try:
        run(check)
        print('COPY heap batch checks passed')
    finally:
        check.close()
