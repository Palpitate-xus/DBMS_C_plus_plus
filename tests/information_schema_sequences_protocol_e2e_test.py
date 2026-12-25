"""Sequence declarations and pg_sequence lookup through both PostgreSQL protocols."""
import socket
import struct
from pathlib import Path

from compat.numeric_type_review import Review
from pg_foreign_key_catalog_protocol_e2e_test import relation_oid, value
from session_setting_functions_protocol_e2e_test import Wire


VIEW = 'information_schema.sequences'
COLUMNS = ('sequence_catalog sequence_schema sequence_name data_type numeric_precision '
           'numeric_precision_radix numeric_scale start_value minimum_value maximum_value '
           'increment cycle_option').split()
TYPES = [19, 19, 19, 1043, 23, 23, 23, 1043, 1043, 1043, 1043, 1043]
QUERY = (f"SELECT * FROM {VIEW} WHERE sequence_name IN "
         "('seq_invoice','seq_bill_id_seq','seq_bill_autoid_seq','seq_invoice','seq_missing') "
         "ORDER BY sequence_name, sequence_schema")


def check(w, oid, rows, ready=b'I'):
    frames = w.send_statements(QUERY)
    w.check(QUERY, frames, rows=rows, fields=list(zip(COLUMNS, TYPES)),
            tag=f'SELECT {len(rows)}', ready=ready)
    expected = [(column.encode(), oid, i, t, {19: 64, 1043: -1, 23: 4}[t], 7 if i == 12 else -1, 0)
                for i, (column, t) in enumerate(zip(COLUMNS, TYPES), 1)]
    actual = w.client.row_description_fields(frames)
    assert actual == expected, (actual, expected)


def check_sequence_errors(w):
    for expr, state, fields in [
        ("currval('east.seq_invoice')", '55000', [('currval', 20)]),
        ("lastval()", '55000', [('lastval', 20)]),
        ("currval('east.seq_invoice') AS n, 2 AS y", '55000', [('n', 20), ('y', 23)]),
        ("abs(currval('east.seq_invoice'))", '55000', [('abs', 20)]),
        ("setval('east.seq_invoice', 40000, false)", '22003', [('setval', 20)]),
        ("setval('east.seq_invoice', 0)", '22003', [('setval', 20)]),
        ("nextval('absent_seq')", '42P01', []),
        ("currval('absent_seq')", '42P01', []),
        ("setval('absent_seq', 12, true)", '42P01', []),
    ]:
        frames = w.send_statements('SELECT ' + expr)
        w.check(expr, frames, fields=fields, state=state, tag=None)
        expected = (b'12TEZ' if w.extended else b'TEZ') if fields else b'EZ'
        assert b''.join(k for k, _ in frames) == expected, (expr, frames)


def check_binary(w, oid, rows):
    frames = w.exchange(w.parse(QUERY) + w.bind(result_format=1) +
                        w.describe_portal() + w.execute() + w.packet(b'S'))
    assert frames[-1] == (b'Z', b'I') and not any(k == b'E' for k, _ in frames), frames
    description = w.client.row_description_fields(frames)
    assert [(d[1], d[2], d[3], d[-1]) for d in description] == [
        (oid, i, t, 1) for i, t in enumerate(TYPES, 1)]
    expected = [[struct.pack('!i', int(v)) if t == 23 else v.encode()
                 for v, t in zip(row, TYPES)] for row in rows]
    assert w.client.data_row_values(frames) == expected, frames


def check_temporary(r, w):
    w.command('CREATE TEMP SEQUENCE seq_local AS bigint INCREMENT -1', 'CREATE SEQUENCE')
    sql = (f"SELECT data_type,minimum_value,maximum_value,increment FROM {VIEW} "
           "WHERE sequence_name='seq_local'")
    w.query(sql, rows=[['bigint', '-9223372036854775808', '-1', '-1']])
    with socket.create_connection(r.sock.getpeername(), timeout=r.runner.wire_timeout()) as other:
        if r.server:
            r.client.startup(other, 'alice', 'info')
        else:
            _, _, user, db, password = r.runner._reference_connection_settings()
            r.client.startup_reference(other, user, db, password)
        Wire(r.client, other).query(sql, rows=[], tag='SELECT 0')
    w.command('DROP SEQUENCE seq_local', 'DROP SEQUENCE')


def check_file_reads(r, w, east_oid):
    # Only in our private test directory. A selective lookup must not
    # read another sequence's file, while a scan must still report damage.
    path = Path(r.server['dir']) / 'info' / 'seq_unrelated.seq'
    saved = path.with_suffix('.saved')
    path.rename(saved)
    try:
        w.query(f'SELECT seqstart FROM pg_sequence WHERE seqrelid={east_oid}', rows=[['12']])
        w.query(f"SELECT start_value FROM {VIEW} WHERE sequence_name='seq_invoice' "
                "AND sequence_schema='east'", rows=[['12']])
        w.query('SELECT seqstart FROM pg_sequence WHERE seqrelid=0', rows=[], tag='SELECT 0')
        w.query('SELECT * FROM pg_sequence', tag=None, state='XX001')
        w.query(f'SELECT seqstart FROM pg_sequence WHERE seqrelid={east_oid} OR seqcycle',
                tag=None, state='XX001')
        w.query(f"SELECT * FROM {VIEW} WHERE sequence_schema='east' AND sequence_name='seq_invoice'",
                tag=None, state='XX001')
        w.query(f"SELECT * FROM {VIEW} WHERE sequence_name='seq_unrelated'", tag=None, state='XX001')
    finally:
        saved.rename(path)


def main():
    r = Review('sequence_declarations')
    try:
        w = Wire(r.client, r.sock)
        db = value(w, 'SELECT current_database()')
        oid = int(relation_oid(w, VIEW))
        check(w, oid, [])
        w.command('CREATE SCHEMA east', 'CREATE SCHEMA')
        w.command('CREATE SEQUENCE east.seq_invoice AS smallint START 12 INCREMENT 2 CACHE 4 CYCLE',
                  'CREATE SEQUENCE')
        w.command('CREATE SEQUENCE seq_invoice AS integer INCREMENT -1', 'CREATE SEQUENCE')
        w.command('CREATE SEQUENCE seq_unrelated', 'CREATE SEQUENCE')
        w.command('CREATE TABLE seq_bill(id serial, autoid integer GENERATED ALWAYS AS IDENTITY)', 'CREATE TABLE')
        w.command('CREATE TABLE sequences(i integer)', 'CREATE TABLE')
        w.command('INSERT INTO sequences VALUES (42)', 'INSERT 0 1')
        east_oid = relation_oid(w, 'east.seq_invoice')
        rows = [
            [db, 'public', 'seq_bill_id_seq', 'integer', '32', '2', '0', '1', '1', '2147483647', '1', 'NO'],
            [db, 'east', 'seq_invoice', 'smallint', '16', '2', '0', '12', '1', '32767', '2', 'YES'],
            [db, 'public', 'seq_invoice', 'integer', '32', '2', '0', '-1', '-2147483648', '-1', '-1', 'NO'],
        ]
        altered = [rows[0], rows[1][:7] + ['20', '1', '32767', '3', 'NO'], rows[2]]
        for extended in [False, True]:
            w = Wire(r.client, r.sock, extended)
            check(w, oid, rows)
            check_sequence_errors(w)
            w.query('SELECT i FROM sequences', rows=[['42']])
            w.command('SET search_path=information_schema,public', 'SET')
            w.query("SELECT count(*) FROM sequences WHERE sequence_name='seq_invoice'", rows=[['2']])
            w.command('SET search_path=public', 'SET')
            for condition in [f'seqrelid={east_oid}', f'{east_oid}=seqrelid',
                              "seqrelid='east.seq_invoice'::regclass"]:
                w.query('SELECT seqstart,seqcycle FROM pg_sequence WHERE ' + condition,
                        rows=[['12', 't']], fields=[('seqstart', 20), ('seqcycle', 16)])
            frames = w.send_statements(f'SELECT * FROM pg_sequence WHERE seqrelid={east_oid}')
            w.check('pg_sequence source', frames, rows=[[east_oid, '21', '12', '2', '32767', '1', '4', 't']])
            assert [(f[1], f[2], f[3]) for f in w.client.row_description_fields(frames)] == [
                (2224, i, t) for i, t in enumerate([26, 26, 20, 20, 20, 20, 20, 16], 1)]
            w.query("WITH x AS (SELECT * FROM information_schema.sequences) "
                    "SELECT increment FROM x WHERE sequence_name='seq_invoice' AND sequence_schema='east'",
                    rows=[['2']])
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('ALTER SEQUENCE east.seq_invoice START 20 INCREMENT 3 NO CYCLE', 'ALTER SEQUENCE', b'T')
            check(w, oid, altered, b'T')
            w.command('ROLLBACK', 'ROLLBACK')
            check(w, oid, rows)
            if r.server:
                check_file_reads(r, w, east_oid)
            print('PASS', 'extended' if extended else 'simple')
        check_temporary(r, w)
        w.query("SELECT nextval('east.seq_invoice')", rows=[['12']])
        check_binary(w, oid, rows)
        w.query("SELECT nextval('east.seq_invoice')", rows=[['14']])
        print('PASS binary and temporary')
        w.command('ALTER SEQUENCE east.seq_invoice START 20 INCREMENT 3 NO CYCLE', 'ALTER SEQUENCE')
        check(w, oid, altered)
        if r.server:
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('DROP SEQUENCE east.seq_invoice', 'DROP SEQUENCE', b'T')
            check(w, oid, [rows[0], rows[2]], b'T')
            r.runner.restart_ours_after_crash(r.server, r.client)
            r.sock = r.server['sock']
            w = Wire(r.client, r.sock, True)
            assert int(relation_oid(w, VIEW)) == oid and relation_oid(w, 'east.seq_invoice') == east_oid
            check(w, oid, altered)
            w.query(f'DROP VIEW {VIEW}', tag=None, state='2BP01')
            print('PASS recovery')
        w.command('DROP SEQUENCE east.seq_invoice', 'DROP SEQUENCE')
        w.command('CREATE SEQUENCE east.seq_invoice', 'CREATE SEQUENCE')
        assert relation_oid(w, 'east.seq_invoice') != east_oid
        w.query(f'SELECT seqstart FROM pg_sequence WHERE seqrelid={east_oid}', rows=[], tag='SELECT 0')
        w.command('DROP TABLE seq_bill', 'DROP TABLE')
        w.command('DROP TABLE sequences', 'DROP TABLE')
        for seq in ['east.seq_invoice', 'seq_invoice', 'seq_unrelated']:
            w.command('DROP SEQUENCE ' + seq, 'DROP SEQUENCE')
        w.command('DROP SCHEMA east', 'DROP SCHEMA')
        check(w, oid, [])
    finally:
        r.close()


if __name__ == '__main__':
    main()
