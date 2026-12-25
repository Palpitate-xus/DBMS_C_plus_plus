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


def check_generation(r, w):
    w.command('CREATE SEQUENCE pv_check CACHE 4', 'CREATE SEQUENCE')
    oid = relation_oid(w, 'pv_check')
    query = f'SELECT nextval({oid}::oid)'
    w.query(query, rows=[['1']])
    path = Path(r.server['dir']) / 'info' / 'pv_check.seq'
    declaration = path.read_bytes()
    generation = declaration.split()[12]
    runtime = path.parent / '.sequence_runtime' / generation.decode()
    data = runtime.read_bytes()
    assert len(generation) == 36 and data.split()[1] == generation
    for invalid in (b'A' + generation[1:], generation[:8] + b'0' + generation[9:],
                    b'g' + generation[1:], generation[:-1]):
        # Supply a matching file so merely checking its existence cannot pass.
        fake = runtime.with_name(invalid.decode())
        assert not fake.exists()
        try:
            fake.write_bytes(data.replace(generation, invalid))
            path.write_bytes(declaration.replace(generation, invalid))
            w.query(query, state='XX001', tag=None)
        finally:
            path.write_bytes(declaration)
            fake.unlink(missing_ok=True)
    try:
        runtime.write_bytes(data[:-2] + b'9' + data[-1:])
        w.query(query, state='XX001', tag=None)
    finally:
        runtime.write_bytes(data)
    w.query(query, rows=[['2']])
    w.command('DROP SEQUENCE pv_check', 'DROP SEQUENCE')


def check_sequence_arguments(w):
    w.command('CREATE SEQUENCE pv_shop.pv_ref START 7 INCREMENT 3 CACHE 4', 'CREATE SEQUENCE')
    oid = relation_oid(w, 'pv_shop.pv_ref')
    # A name consisting only of digits is different from an OID input.
    w.command(f'CREATE SEQUENCE "{oid}" START 99', 'CREATE SEQUENCE')
    w.query(f"SELECT nextval('{oid}')", rows=[['7']], fields=[('nextval', 20)])
    w.query(f"SELECT nextval('{oid}'::text)", rows=[['99']])
    w.query(f'SELECT currval({oid}::bigint)', rows=[['7']])
    w.query(f'SELECT pg_catalog.nextval({oid}::oid)', rows=[['10']])
    w.query(f"SELECT currval('pv_shop.pv_ref'::regclass::oid)", rows=[['10']])
    w.query(f'SELECT nextval(oid) FROM pg_class WHERE oid={oid}', rows=[['13']])
    w.query(f'SELECT setval({oid}, 27, false)', rows=[['27']])
    w.query(f'SELECT currval({oid})', rows=[['13']])
    w.query('SELECT lastval()', rows=[['13']])
    w.query("SELECT nextval('pv_shop.pv_ref'::varchar)", rows=[['27']])
    w.command('ALTER SEQUENCE pv_shop.pv_ref RENAME TO pv_moved', 'ALTER SEQUENCE')
    w.query(f"SELECT nextval('{oid}'::oid)", rows=[['30']])
    w.query(f'SELECT setval(oid, 70) FROM pg_class WHERE oid={oid}', rows=[['70']])
    w.query(f'SELECT currval({oid}::regclass)', rows=[['70']])
    for call, state in [
        ("nextval('pv_shop.pv_moved'::name)", '42883'),
        ("currval('pv_shop.pv_moved'::char(20))", '42883'),
        (f"setval({oid}, 11, 1)", '42883'), (f"setval({oid}, '11'::text)", '42883'),
        (f"setval({oid}, 'invalid')", '22P02'), ("nextval(0)", 'XX000'),
        ("nextval('pg_class')", '42809'), ("nextval('pv_missing') LIMIT 0", '42P01'),
        ("nextval('pv_missing'::text)", '42P01'), ('lastval(1)', '42883')
    ]:
        sql = 'SELECT ' + call
        messages = w.send_statements(sql)
        w.check(sql, messages, state=state, tag=None)
        runtime = state in ('XX000', '42809') or call == "nextval('pv_missing'::text)"
        expected = (b'12TEZ' if w.extended else b'TEZ') if runtime else b'EZ'
        assert b''.join(k for k, _ in messages) == expected, (sql, messages)
    w.query("SELECT nextval('pv_missing'::text) LIMIT 0", rows=[], tag='SELECT 0')
    w.query(f'SELECT setval({oid}, NULL)', rows=[[None]])
    w.query('SELECT nextval(NULL::oid)', rows=[[None]])
    w.query(f'SELECT nextval({oid})', rows=[['73']])
    w.command('DROP SEQUENCE pv_shop.pv_moved', 'DROP SEQUENCE')
    w.command('CREATE SEQUENCE pv_shop.pv_moved', 'CREATE SEQUENCE')
    for call in [f'nextval({oid})', f'currval({oid})', f'setval({oid}, 4)']:
        w.query('SELECT ' + call, state='XX000', tag=None)
    w.query("SELECT nextval('pv_shop.pv_moved')", rows=[['1']])
    w.command('DROP SEQUENCE pv_shop.pv_moved', 'DROP SEQUENCE')
    w.command(f'DROP SEQUENCE "{oid}"', 'DROP SEQUENCE')


def check_wire_parameters(w):
    w.command('CREATE SEQUENCE pv_arg', 'CREATE SEQUENCE')
    oid = int(relation_oid(w, 'pv_arg'))

    def binary_result(expression, types, arguments, result, declared=(), binary=1):
        frames = w.exchange(w.parse('SELECT ' + expression, oids=declared) +
                            w.packet(b'D', b'S\0') +
                            w.bind(arguments=arguments, input_formats=(binary,), result_format=1) +
                            w.describe_portal() + w.execute() + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == b'1tT2TDCZ', (expression, frames)
        assert frames[1][1] == struct.pack('!H' + 'I' * len(types), len(types), *types), frames
        assert w.client.data_row_values(frames) == [[struct.pack('!q', result)]], frames
        assert frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')], frames

    expected = 0
    for declared in (0, 26, 2205, 23, 25):
        for binary in (0, 1):
            argument = (b'pv_arg' if declared == 25 else
                        struct.pack('!I', oid) if binary else str(oid).encode())
            expected += 1
            binary_result('nextval($1)', [declared or 2205], [argument], expected, (declared,), binary)
    # Describe cannot consume a number. DISTINCT goes through a different
    # validation path from a plain target list.
    for shape in ('SELECT ', 'SELECT DISTINCT '):
        for argument, state in (('true', '42883'), ("'pv_missing'", '42P01'), ("'pv_arg'", None)):
            sql = shape + 'nextval(' + argument + ')'
            frames = w.exchange(w.parse(sql) + w.packet(b'D', b'S\0') + w.packet(b'S'))
            w.check(sql, frames, tag=None, state=state)
            assert b''.join(k for k, _ in frames) == (b'EZ' if state else b'1tTZ'), (sql, frames)
    w.query('SELECT currval(' + str(oid) + ')', rows=[['10']])
    w.command('CREATE FUNCTION public.nextval(text) RETURNS bigint LANGUAGE SQL '
              'AS $$ SELECT 501::bigint $$', 'CREATE FUNCTION')
    w.query("SELECT nextval('pv_arg')", rows=[['501']])
    w.query("SELECT nextval('pv_arg'::text)", rows=[['501']])
    w.query("SELECT pg_catalog.nextval('pv_arg')", rows=[['11']])
    w.query(f'SELECT nextval({oid}::regclass)', rows=[['12']])
    w.command('DROP FUNCTION public.nextval(text)', 'DROP FUNCTION')
    # A constant beside a parameter must not suppress type inference.
    for expression, types, arguments, result in [
        ('setval($1, 31)', [2205], [struct.pack('!I', oid)], 31),
        ("setval('pv_arg', $1)", [20], [struct.pack('!q', 33)], 33),
        ("setval('pv_arg', 35, $1)", [16], [b'\x00'], 35),
        ('nextval($1)', [2205], [struct.pack('!I', oid)], 35),
        ('setval($1, $2, false)', [2205, 20], [struct.pack('!I', oid), struct.pack('!q', 37)], 37),
        ('setval($1, $2, $3)', [2205, 20, 16], [struct.pack('!I', oid), struct.pack('!q', 42), b'\x01'], 42),
        ('currval($1)', [2205], [struct.pack('!I', oid)], 42)
    ]:
        binary_result(expression, types, arguments, result)
    w.command('DROP SEQUENCE pv_arg', 'DROP SEQUENCE')


def check_legacy_function(server, w):
    # A text overload from the older on-disk format must be visible even
    # when there is no V3 routine folder. No real sequence has this name.
    root = Path(server['dir']) / 'info' / '.funcs'
    contents = b'PARAMS2:1:x4:text\nSELECT 500::bigint\ni\nsql\nRETURNS:bigint\nSTRICT:0\n'
    for schema, folder in [('public', root), ('pv_shop', root / '.namespaces' / 'pv_shop')]:
        folder.mkdir(parents=True, exist_ok=True)
        file = folder / 'nextval.func'
        with file.open('xb') as out:
            out.write(contents)
        try:
            w.command(f'SET search_path TO {schema}', 'SET')
            w.query("SELECT nextval('pv_no_legacy_sequence')", rows=[['500']])
            assert file.read_bytes() == contents
        finally:
            file.unlink()
        w.query("SELECT nextval('pv_no_legacy_sequence')", tag=None, state='42P01')
        w.command('RESET search_path', 'RESET')


def check_routine_path(w):
    w.command('CREATE SEQUENCE pv_route START 81', 'CREATE SEQUENCE')
    w.query("SELECT nextval('pv_route')", rows=[['81']])
    w.command('CREATE FUNCTION pv_shop.nextval(text) RETURNS bigint LANGUAGE SQL '
              'AS $$ SELECT 501::bigint $$', 'CREATE FUNCTION')
    w.command('CREATE FUNCTION pv_shop.setval(text, integer) RETURNS bigint LANGUAGE SQL '
              'AS $$ SELECT 502::bigint $$', 'CREATE FUNCTION')
    w.command('SET search_path TO pv_absent, public, pv_shop', 'SET')
    w.query("SELECT nextval('pv_not_a_sequence')", rows=[['501']])
    w.query("SELECT setval('pv_route', 42)", rows=[['502']])
    w.query("SELECT pg_catalog.nextval('pv_route')", rows=[['82']])
    w.command('SET search_path TO public', 'SET')
    w.query("SELECT nextval('pv_route')", rows=[['83']])
    w.query("SELECT nextval('pv_not_a_sequence')", tag=None, state='42P01')
    w.command('SET search_path TO pv_shop, pg_catalog, public', 'SET')
    w.query("SELECT nextval('pv_route')", rows=[['501']])
    w.command('DROP FUNCTION pv_shop.nextval(text)', 'DROP FUNCTION')
    w.command('DROP FUNCTION pv_shop.setval(text, integer)', 'DROP FUNCTION')
    w.query("SELECT nextval('pv_route')", rows=[['84']])
    w.command('RESET search_path', 'RESET')
    w.command('DROP SEQUENCE pv_route', 'DROP SEQUENCE')


def check_reversed_bounds(w):
    def invalid_type_syntax(sql):
        frames = w.send_statements(sql)
        w.check(sql, frames, tag=None, state='42601')
        assert [kind for kind, _ in frames] == [b'E', b'Z'], frames

    invalid_type_syntax('CREATE SEQUENCE pv_reverse AS integer[]')
    w.query('CREATE SEQUENCE pv_reverse AS text', tag=None, state='22023')
    w.query('CREATE SEQUENCE pv_reverse AS "integer"', tag=None, state='42704')
    for initial, target, step, oid, low, high in [
        ('', 'integer', -1, '23', '-2147483648', '2147483647'),
        (' INCREMENT -1', 'bigint', 1, '20', '-9223372036854775808', '9223372036854775807'),
    ]:
        w.command('CREATE SEQUENCE pv_reverse AS smallint' + initial, 'CREATE SEQUENCE')
        invalid_type_syntax('ALTER SEQUENCE pv_reverse AS pg_catalog.int4[]')
        w.query("SELECT nextval('pv_reverse')", rows=[[str(-step)]])
        w.command(f'ALTER SEQUENCE pv_reverse AS {target} INCREMENT {step} NO MINVALUE NO MAXVALUE',
                  'ALTER SEQUENCE')
        w.query("SELECT data_type::oid, min_value, max_value, increment_by FROM pg_sequences "
                "WHERE sequencename='pv_reverse'", rows=[[oid, low, high, str(step)]])
        w.query('ALTER SEQUENCE pv_reverse MINVALUE 1 MAXVALUE 1', state='22023', tag=None)
        w.query("SELECT nextval('pv_reverse')", rows=[['0']])
        w.command('DROP SEQUENCE pv_reverse', 'DROP SEQUENCE')


def check_identity_cache(first, second):
    seq = 'pv_reserve_id_seq'
    column = 'ALTER TABLE pv_reserve ALTER COLUMN id '
    # Each session has four numbers left. No nextval between DDL and rollback
    # may implicitly invalidate the old reservation on behalf of the DDL.
    for sql, outcome, error, expected, peer in [
        (column + 'SET GENERATED BY DEFAULT', 'COMMIT', None, '11', '7'),
        (column + 'SET CACHE 5', 'ROLLBACK', None, '11', '7'),
        (column + 'RESTART WITH 31', 'SAVEPOINT', None, '11', '7'),
        (column + 'TYPE bigint', 'ROLLBACK', None, '11', '7'),
        ('TRUNCATE pv_reserve RESTART IDENTITY', 'ROLLBACK', None, '11', '7'),
        ('TRUNCATE pv_reserve CONTINUE IDENTITY', 'COMMIT', None, '2', '7'),
        (column + 'SET INCREMENT BY 0', 'ROLLBACK', '22023', '2', '7'),
        (f'ALTER SEQUENCE {seq} OWNED BY NONE', 'ROLLBACK', '0A000', '11', '7'),
        (column + 'RESTART WITH 31', 'COMMIT', None, '31', '36'),
    ]:
        first.command('CREATE TABLE pv_reserve(id integer GENERATED ALWAYS AS IDENTITY (CACHE 5))',
                      'CREATE TABLE')
        take = f"SELECT nextval('{seq}')"
        first.query(take, rows=[['1']])
        second.query(take, rows=[['6']])
        first.command('BEGIN', 'BEGIN', b'T')
        if outcome == 'SAVEPOINT':
            first.command('SAVEPOINT before_change', 'SAVEPOINT', b'T')
        if error:
            first.query(sql, state=error, tag=None, ready=b'E')
        else:
            tag = 'TRUNCATE TABLE' if sql.startswith('TRUNCATE') else 'ALTER TABLE'
            first.command(sql, tag, b'T')
        if outcome == 'SAVEPOINT':
            first.command('ROLLBACK TO before_change', 'ROLLBACK', b'T')
            outcome = 'COMMIT'
        first.command(outcome, outcome)
        for conn, last, number in [(first, '1', expected), (second, '6', peer)]:
            conn.query(f"SELECT currval('{seq}'),lastval()", rows=[[last, last]])
            conn.query(take, rows=[[number]])
        first.command('DROP TABLE pv_reserve', 'DROP TABLE')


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
            check_reversed_bounds(w)
            check_derived_limits(w)
            check_sequence_arguments(w)
            if r.server:
                check_legacy_function(r.server, w)
            check_routine_path(w)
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
        check_wire_parameters(w)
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
            peer.query(f'SELECT currval({temp_oid}::oid)', state='55000', tag=None)
            peer.query(f'SELECT nextval({temp_oid}::oid)', state='0A000', tag=None)
            peer.query(f'SELECT setval({temp_oid}::oid, 99)', state='0A000', tag=None)
            w.query(f'SELECT currval({temp_oid}::oid)', rows=[['1']])
            check(peer, view_oid, owner, '16')
            peer.query("SELECT currval('pv_shop.pv_ticket')", state='55000', tag=None)
            peer.query("SELECT nextval('pv_shop.pv_ticket')", rows=[['19']])
            check(w, view_oid, owner, '28')
            w.query("SELECT currval('pv_shop.pv_ticket')", rows=[['7']])
            w.query("SELECT nextval('pv_shop.pv_ticket')", rows=[['10']])
            check_blocks(w, peer)
            for extended in (False, True):
                check_identity_cache(Wire(r.client, r.sock, extended), Wire(r.client, other, extended))
        w.command('DROP SEQUENCE pv_temp', 'DROP SEQUENCE')
        if r.server:
            check_selective_read(r, w)
            check_generation(r, w)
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
            w.command('CREATE SEQUENCE pv_restore AS smallint', 'CREATE SEQUENCE')
            w.query("SELECT nextval('pv_restore')", rows=[['1']])
            w.command('ALTER SEQUENCE pv_restore AS integer INCREMENT -1 NO MINVALUE NO MAXVALUE',
                      'ALTER SEQUENCE')
            w.command('CREATE TABLE pv_crash(id integer GENERATED ALWAYS AS IDENTITY (CACHE 5))',
                      'CREATE TABLE')
            w.query("SELECT nextval('pv_crash_id_seq')", rows=[['1']])
            w.command('BEGIN', 'BEGIN', b'T')
            w.command('TRUNCATE pv_crash RESTART IDENTITY', 'TRUNCATE TABLE', b'T')
            w.command('DROP SEQUENCE pv_shop.pv_ticket', 'DROP SEQUENCE', b'T')
            w.query(LAST, tag=None, state='42P01', ready=b'E')
            r.runner.restart_ours_after_crash(r.server, r.client)
            r.sock = r.server['sock']
            w = Wire(r.client, r.sock, True)
            w.query("SELECT data_type::oid, min_value, max_value, increment_by FROM pg_sequences "
                    "WHERE sequencename='pv_restore'", rows=[['23', '-2147483648', '2147483647', '-1']])
            w.query("SELECT nextval('pv_restore')", rows=[['0']])
            w.query("SELECT currval('pv_crash_id_seq')", state='55000', tag=None)
            w.query("SELECT nextval('pv_crash_id_seq')", rows=[['6']])
            w.command('DROP TABLE pv_crash', 'DROP TABLE')
            w.command('DROP SEQUENCE pv_restore', 'DROP SEQUENCE')
            assert relation_oid(w, 'pv_shop.pv_ticket') == oid
            assert int(relation_oid(w, 'pg_catalog.pg_sequences')) == view_oid
            check(w, view_oid, owner, '52')
            w.query(f'SELECT currval({oid}::oid)', state='55000', tag=None)
            w.query(f'SELECT nextval({oid}::oid)', rows=[['55']])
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
