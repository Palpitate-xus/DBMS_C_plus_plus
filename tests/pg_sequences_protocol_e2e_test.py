"""Read PostgreSQL sequence reservations without consuming session values."""
from pathlib import Path
import socket
import struct

from compat.numeric_type_review import Review
from pg_foreign_key_catalog_protocol_e2e_test import relation_oid, value
from session_setting_functions_protocol_e2e_test import Wire


COLUMNS = ('schemaname sequencename sequenceowner data_type start_value min_value max_value '
           'increment_by cycle cache_size last_value').split()
TYPES = [19, 19, 19, 2206, 20, 20, 20, 20, 16, 20, 20]
WIDTHS = [64, 64, 64, 4, 8, 8, 8, 8, 1, 8, 8]
SELECT = ("SELECT * FROM pg_catalog.pg_sequences WHERE sequencename IN "
          "('pv_ticket','pv_ticket','pv_missing') ORDER BY schemaname")
LAST = "SELECT pg_sequence_last_value('pv_shop.pv_ticket')"


def check(w, view_oid, owner, last, ready=b'I'):
    rows = [
        ['public', 'pv_ticket', owner, 'smallint', '-1', '-32768', '-1', '-1', 't', '1', None],
        ['pv_shop', 'pv_ticket', owner, 'integer', '7', '1', '2147483647', '3', 'f', '4', last],
    ]
    frames = w.send_statements(SELECT)
    w.check(SELECT, frames, rows=rows, fields=list(zip(COLUMNS, TYPES)), tag='SELECT 2', ready=ready)
    assert w.client.row_description_fields(frames) == [
        (col.encode(), view_oid, i, typ, width, -1, 0)
        for i, (col, typ, width) in enumerate(zip(COLUMNS, TYPES, WIDTHS), 1)]
    w.query(LAST, rows=[[last]], fields=[('pg_sequence_last_value', 20)], ready=ready)
    return rows


def binary(w, view_oid, rows):
    frames = w.exchange(w.parse(SELECT) + w.bind(result_format=1) +
                        w.describe_portal() + w.execute() + w.packet(b'S'))
    assert frames[-1] == (b'Z', b'I') and not any(k == b'E' for k, _ in frames), frames
    assert w.client.row_description_fields(frames) == [
        (col.encode(), view_oid, i, typ, width, -1, 1)
        for i, (col, typ, width) in enumerate(zip(COLUMNS, TYPES, WIDTHS), 1)]

    def encode(v, typ):
        if v is None:
            return None
        if typ == 19:
            return v.encode()
        if typ == 2206:
            return struct.pack('!I', {'integer': 23, 'smallint': 21}[v])
        if typ == 16:
            return struct.pack('!?', v == 't')
        return struct.pack('!q', int(v))

    assert w.client.data_row_values(frames) == [
        [encode(v, t) for v, t in zip(row, TYPES)] for row in rows], frames


def check_selective_read(r, w):
    path = Path(r.server['dir']) / 'info' / 'pv_spare.seq'
    saved = path.with_suffix('.saved')
    path.rename(saved)
    try:
        w.query("SELECT last_value FROM pg_sequences WHERE sequencename='pv_ticket' "
                "AND schemaname='pv_shop'", rows=[['28']])
        w.query(LAST, rows=[['28']])
        w.query("SELECT * FROM pg_sequences WHERE sequencename='pv_missing'", rows=[], tag='SELECT 0')
        for where in ['', " WHERE sequencename='pv_spare'", " WHERE sequencename='pv_ticket' OR cycle"]:
            w.query('SELECT * FROM pg_sequences' + where, state='XX001', tag=None)
        w.query("SELECT pg_sequence_last_value('pv_spare')", state='XX001', tag=None)
    finally:
        saved.rename(path)


def check_blocks(first, second):
    first.command('CREATE SEQUENCE pv_block START 7 INCREMENT 3 CACHE 4', 'CREATE SEQUENCE')

    def take(w, expected, ready=b'I'):
        w.query("SELECT nextval('pv_block')", rows=[[str(expected)]], ready=ready)

    take(first, 7)
    take(second, 19)
    first.query("SELECT setval('pv_block', 100, false)", rows=[['100']])
    take(second, 22)
    take(first, 100)
    first.command('DISCARD SEQUENCES', 'DISCARD SEQUENCES')
    take(first, 112)
    take(second, 25)
    first.command('ALTER SEQUENCE pv_block INCREMENT 5', 'ALTER SEQUENCE')
    take(second, 126)
    take(first, 146)
    second.command('BEGIN', 'BEGIN', b'T')
    take(second, 131, b'T')
    second.command('ROLLBACK', 'ROLLBACK')
    take(second, 136)
    first.command('BEGIN', 'BEGIN', b'T')
    first.command('ALTER SEQUENCE pv_block RESTART WITH 800', 'ALTER SEQUENCE', b'T')
    take(first, 800, b'T')
    first.command('ROLLBACK', 'ROLLBACK')
    take(first, 166)
    take(second, 141)
    second.command('DISCARD ALL', 'DISCARD ALL')
    take(second, 186)
    take(second, 191)
    take(first, 171)
    first.query("SELECT pg_sequence_last_value('pv_block')", rows=[['201']])
    first.command('DROP SEQUENCE pv_block', 'DROP SEQUENCE')

    first.command('CREATE SEQUENCE pv_end START 2 INCREMENT 3 MAXVALUE 10 CACHE 8', 'CREATE SEQUENCE')
    first.query("SELECT nextval('pv_end')", rows=[['2']])
    second.query("SELECT nextval('pv_end')", state='2200H', tag=None)
    for n in ('5', '8'):
        first.query("SELECT nextval('pv_end')", rows=[[n]])
    first.query("SELECT nextval('pv_end')", state='2200H', tag=None)
    first.command('DROP SEQUENCE pv_end', 'DROP SEQUENCE')


def check_derived_limits(w):
    w.command('CREATE SEQUENCE pv_limit CACHE 5', 'CREATE SEQUENCE')
    w.command('CREATE TABLE pv_inputs(id integer)', 'CREATE TABLE')
    w.command('INSERT INTO pv_inputs VALUES (1),(2),(3)', 'INSERT 0 3')
    source = "SELECT nextval('pv_limit') AS n"
    producers = [source, source + ' FROM pv_inputs', source + ' FROM pv_inputs ORDER BY n',
                 f'SELECT * FROM ({source}) z', source + ' UNION ALL ' + source]
    for producer in producers:
        for limit in ['LIMIT 0', 'LIMIT 0 OFFSET 2', 'FETCH FIRST 0 ROWS ONLY']:
            w.query(f'SELECT * FROM ({producer}) q {limit}', rows=[], tag='SELECT 0', fields=[('n', 20)])
            w.query("SELECT currval('pv_limit')", state='55000', tag=None)
    w.query("SELECT * FROM (SELECT bad FROM pv_inputs) q LIMIT 0", state='42703', tag=None)
    w.query("SELECT pg_sequence_last_value('pv_limit')", rows=[[None]])
    for producer, first, consumed in zip(producers, [1, 2, 3, 6, 7], [1, 2, 5, 6, 7]):
        w.query(f'SELECT * FROM ({producer}) q LIMIT 1', rows=[[str(first)]], fields=[('n', 20)])
        w.query("SELECT currval('pv_limit')", rows=[[str(consumed)]])
    w.command('DROP TABLE pv_inputs', 'DROP TABLE')
    w.command('DROP SEQUENCE pv_limit', 'DROP SEQUENCE')


def main():
    r = Review('pg_sequences')
    try:
        w = Wire(r.client, r.sock)
        view_oid = int(relation_oid(w, 'pg_catalog.pg_sequences'))
        w.query(SELECT, rows=[], tag='SELECT 0', fields=list(zip(COLUMNS, TYPES)))
        w.command('CREATE SCHEMA pv_shop', 'CREATE SCHEMA')
        w.command('CREATE SEQUENCE pv_shop.pv_ticket AS integer START 7 INCREMENT 3 CACHE 4', 'CREATE SEQUENCE')
        w.command('CREATE SEQUENCE pv_ticket AS smallint INCREMENT -1 CYCLE', 'CREATE SEQUENCE')
        w.command('CREATE SEQUENCE pv_spare', 'CREATE SEQUENCE')
        w.command('CREATE TABLE pv_bill(id serial, num bigint GENERATED ALWAYS AS IDENTITY)', 'CREATE TABLE')
        oid = relation_oid(w, 'pv_shop.pv_ticket')
        owner = value(w, f'SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid={oid}')
        for ext in (False, True):
            w = Wire(r.client, r.sock, ext)
            check_derived_limits(w)
            check(w, view_oid, owner, None)
            w.query("SELECT sequencename, data_type::oid, last_value FROM pg_sequences "
                    "WHERE sequencename IN ('pv_bill_num_seq','pv_bill_id_seq') ORDER BY sequencename",
                    rows=[['pv_bill_id_seq', '23', None], ['pv_bill_num_seq', '20', None]], tag='SELECT 2')
            w.query("SELECT pg_catalog.pg_sequence_last_value(NULL)", rows=[[None]])
            for arg, state in [("'pv_absent'", '42P01'), ('0', 'XX000'), ("'pv_bill'", '42809'),
                               ('true', '42883'), ('', '42883'), ('0,1', '42883')]:
                w.query('SELECT pg_sequence_last_value(' + arg + ')', tag=None, state=state)
            w.query("SELECT currval('pv_shop.pv_ticket')", tag=None, state='55000')
        w.query("SELECT nextval('pv_shop.pv_ticket')", rows=[['7']])
        binary(w, view_oid, check(w, view_oid, owner, '16'))
        for ext in (False, True):
            w = Wire(r.client, r.sock, ext)
            for arg in ["'pv_shop.pv_ticket'::text", "'pv_shop.' || 'pv_ticket'", "'pv_shop.pv_ticket'::varchar"]:
                w.query(f"SELECT pg_sequence_last_value({arg})", rows=[['16']], fields=[('pg_sequence_last_value', 20)])
            w.query("SELECT * FROM (SELECT pg_sequence_last_value('pv_shop.pv_ticket') AS n) q",
                    fields=[('n', 20)], rows=[['16']])
        w.query(f'SELECT pg_sequence_last_value(oid) FROM pg_class WHERE oid={oid}', rows=[['16']])
        w.query("WITH v AS (SELECT * FROM pg_sequences) SELECT last_value FROM v "
                "WHERE schemaname='pv_shop'", rows=[['16']])
        w.command('CREATE TEMP SEQUENCE pv_temp', 'CREATE SEQUENCE')
        temp_oid = relation_oid(w, 'pv_temp')
        w.query("SELECT nextval('pv_temp')", rows=[['1']])
        temp_query = "SELECT last_value FROM pg_sequences WHERE sequencename='pv_temp'"
        w.query(temp_query, rows=[['1']])
        with socket.create_connection(r.sock.getpeername(), timeout=r.runner.wire_timeout()) as other:
            if r.server:
                r.client.startup(other, 'alice', 'info')
            else:
                _, _, user, db, password = r.runner._reference_connection_settings()
                r.client.startup_reference(other, user, db, password)
            peer = Wire(r.client, other)
            peer.query(temp_query, rows=[], tag='SELECT 0')
            peer.query(f'SELECT pg_sequence_last_value({temp_oid}::oid)', rows=[[None]])
            check(peer, view_oid, owner, '16')
            peer.query("SELECT currval('pv_shop.pv_ticket')", state='55000', tag=None)
            peer.query("SELECT nextval('pv_shop.pv_ticket')", rows=[['19']])
            check(w, view_oid, owner, '28')
            w.query("SELECT currval('pv_shop.pv_ticket')", rows=[['7']])
            w.query("SELECT nextval('pv_shop.pv_ticket')", rows=[['10']])
            check_blocks(w, peer)
        w.command('DROP SEQUENCE pv_temp', 'DROP SEQUENCE')
        if r.server:
            check_selective_read(r, w)
        w.command('BEGIN', 'BEGIN', b'T')
        w.command('ALTER SEQUENCE pv_shop.pv_ticket RESTART WITH 41', 'ALTER SEQUENCE', b'T')
        check(w, view_oid, owner, None, b'T')
        w.command('ROLLBACK', 'ROLLBACK')
        check(w, view_oid, owner, '28')
        w.query("SELECT setval('pv_shop.pv_ticket', 45, false)", rows=[['45']])
        check(w, view_oid, owner, None)
        w.query("SELECT setval('pv_shop.pv_ticket', 52, true)", rows=[['52']])
        check(w, view_oid, owner, '52')
        if r.server:
            w.query("SELECT nextval('pv_spare')", rows=[['1']])
            w.command('ALTER SEQUENCE pv_spare CACHE 5', 'ALTER SEQUENCE')
            w.query("SELECT nextval('pv_spare')", rows=[['2']])
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('DROP SEQUENCE pv_shop.pv_ticket', 'DROP SEQUENCE', b'T')
            w.query(LAST, tag=None, state='42P01', ready=b'E')
            r.runner.restart_ours_after_crash(r.server, r.client)
            r.sock = r.server['sock']
            w = Wire(r.client, r.sock, True)
            assert relation_oid(w, 'pv_shop.pv_ticket') == oid
            assert int(relation_oid(w, 'pg_catalog.pg_sequences')) == view_oid
            check(w, view_oid, owner, '52')
            w.query("SELECT pg_sequence_last_value('pv_spare')", rows=[['6']])
            w.query("SELECT nextval('pv_spare')", rows=[['7']])
        w.command('DROP SEQUENCE pv_shop.pv_ticket', 'DROP SEQUENCE')
        w.command('CREATE SEQUENCE pv_shop.pv_ticket', 'CREATE SEQUENCE')
        assert relation_oid(w, 'pv_shop.pv_ticket') != oid
        w.query(f'SELECT pg_sequence_last_value({oid}::oid)', state='XX000', tag=None)
        w.query(LAST, rows=[[None]])
        for seq in ['pv_shop.pv_ticket', 'pv_ticket', 'pv_spare']:
            w.command('DROP SEQUENCE ' + seq, 'DROP SEQUENCE')
        w.command('DROP TABLE pv_bill', 'DROP TABLE')
        w.command('DROP SCHEMA pv_shop', 'DROP SCHEMA')
        w.query(SELECT, rows=[], tag='SELECT 0')
        print('PASS pg_sequences and pg_sequence_last_value')
    finally:
        r.close()


if __name__ == '__main__':
    main()
