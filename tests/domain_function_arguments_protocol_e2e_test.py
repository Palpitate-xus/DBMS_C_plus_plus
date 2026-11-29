"""Stored overloads use the declaration of a column, expression or parameter."""
import socket
import sys
from contextlib import ExitStack
from uuid import uuid4

from session_setting_functions_protocol_e2e_test import Wire, runner


def run(wire, schema):
    def command(sql, tag):
        wire.command(sql, tag, b'T')

    def scalar(sql, values):
        for mode in ('simple', 'text', 'binary'):
            frames = wire.send_statements(sql) if mode == 'simple' else wire.exchange(
                wire.parse(sql) + wire.bind(result_format=int(mode == 'binary')) +
                wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            kinds = [kind for kind, _ in frames]
            prefix = [] if mode == 'simple' else [b'1', b'2']
            assert kinds == prefix + [b'T'] + [b'D'] * len(values) + [b'C', b'Z'], (sql, frames)
            assert wire.client.row_description_fields(frames) == [
                (b'v', 0, 0, 25, -1, -1, int(mode == 'binary'))], (sql, frames)
            assert wire.client.data_row_values(frames) == [
                [None if item is None else item.encode()] for item in values], (sql, frames)
            assert frames[-2:] == [(b'C', f'SELECT {len(values)}'.encode() + b'\0'),
                                   (b'Z', b'T')], (sql, frames)

    def reject(sql, state):
        command('SAVEPOINT before_error', 'SAVEPOINT')
        wire.query(sql, tag=None, state=state, ready=b'E')
        command('ROLLBACK TO before_error', 'ROLLBACK')
        command('RELEASE before_error', 'RELEASE')

    command('CREATE SCHEMA ' + schema, 'CREATE SCHEMA')
    command('CREATE SCHEMA ' + schema + '_archive', 'CREATE SCHEMA')
    step = schema + '.step'
    delivery = schema + '.delivery'
    nested = schema + '.nested'
    archive = schema + '_archive.step'
    table = schema + '.jobs'
    view = schema + '.job_view'
    command(f"CREATE TYPE {step} AS ENUM ('queued','完成','')", 'CREATE TYPE')
    command(f"CREATE TYPE {archive} AS ENUM ('','完成','queued','archive-only')", 'CREATE TYPE')
    command(f'CREATE DOMAIN {delivery} AS {step}', 'CREATE DOMAIN')
    command(f'CREATE DOMAIN {nested} AS {delivery}', 'CREATE DOMAIN')
    command(f'CREATE TABLE {table}(id int PRIMARY KEY, s {step}, d {delivery}, n {nested}, b {archive})',
            'CREATE TABLE')
    command(f"INSERT INTO {table} VALUES(1,'完成','完成','完成','完成'),(2,'','','',''),(3,NULL,NULL,NULL,NULL)",
            'INSERT 0 3')
    command(f'CREATE VIEW {view} AS SELECT id,s,d,n,b FROM {table}', 'CREATE VIEW')
    command(f'SET LOCAL search_path = {schema}, public', 'SET')

    enum_oid = int(wire.client.data_row_values(wire.send_statements(
        f"SELECT '{step}'::regtype::oid"))[0][0])
    # Sorting uses each enum's own declaration, including through a derived table.
    # A direct projection also tells the client which original column it returns.
    table_oid = int(wire.client.data_row_values(wire.send_statements(
        f"SELECT '{table}'::regclass::oid"))[0][0])
    done = '完成'.encode()
    for sql, oid, origin, values in [
            (f'SELECT s AS v FROM {table} ORDER BY s', enum_oid, (table_oid, 2), [done, b'', None]),
            (f'SELECT s AS v FROM (SELECT s FROM {table}) q ORDER BY 1 DESC',
             enum_oid, (table_oid, 2), [None, b'', done]),
            (f'WITH q AS (SELECT s FROM {table}) SELECT s AS v FROM q ORDER BY s LIMIT 1',
             enum_oid, (table_oid, 2), [done]),
            (f'SELECT s::text AS v FROM {table} ORDER BY b',
             25, (0, 0), [b'', done, None]),
            (f'SELECT s AS v FROM {table} ORDER BY d::{step} USING >',
             enum_oid, (table_oid, 2), [None, b'', done]),
            (f'SELECT s AS v FROM {table} ORDER BY b USING OPERATOR(pg_catalog.>) NULLS LAST',
             enum_oid, (table_oid, 2), [done, b'', None]),
            (f'SELECT s AS v FROM (SELECT id,s FROM {table}) q ORDER BY 1 USING <,id',
             enum_oid, (table_oid, 2), [done, b'', None]),
            (f'SELECT DISTINCT s FROM {table} ORDER BY s NULLS FIRST',
             enum_oid, (table_oid, 2), [None, done, b'']),
            (f'SELECT s AS v FROM {table} UNION ALL SELECT s FROM {table} ORDER BY 1',
             enum_oid, (0, 0), [done, done, b'', b'', None, None])]:
        for fmt in (0, 1):
            frames = wire.exchange(wire.parse(sql) + wire.packet(b'D', b'S\0') +
                                   wire.bind(result_format=fmt) + wire.describe_portal() +
                                   wire.execute() + wire.packet(b'S'))
            assert [k for k, _ in frames] == [b'1', b't', b'T', b'2', b'T'] + [
                b'D'] * len(values) + [b'C', b'Z'], (sql, frames)
            name = b's' if sql.startswith('SELECT DISTINCT') else b'v'
            for frame, format_code in [(frames[2], 0), (frames[4], fmt)]:
                assert wire.client.row_description_fields([frame]) == [
                    (name, *origin, oid, -1 if oid == 25 else 4, -1, format_code)], (sql, frame)
            assert wire.client.data_row_values(frames) == [[v] for v in values], (sql, frames)
            assert frames[-2:] == [(b'C', f'SELECT {len(values)}'.encode() + b'\0'), (b'Z', b'T')]
    # Pattern operators compare bytes even in a database with a different default collation.
    labels = schema + '.sort_labels'
    command(f'CREATE TABLE {labels}(id int, t text, c char(4))', 'CREATE TABLE')
    command(f"INSERT INTO {labels} VALUES (1,'a','a'),(2,'Z','Z'),(3,'a ','a '),(4,NULL,NULL)", 'INSERT 0 4')
    scalar(f"SELECT t || '' AS v FROM {labels} ORDER BY t USING ~<~ NULLS FIRST,id", [None, 'Z', 'a', 'a '])
    scalar(f'SELECT c::text AS v FROM {labels} ORDER BY c USING ~>~ NULLS LAST FETCH FIRST 1 ROW WITH TIES',
           ['a', 'a'])
    scalar(f"""SELECT (t COLLATE "C"::text) || '' AS v FROM {labels}
               ORDER BY t USING /* direction */ ~<~ NULLS FIRST,id""",
           [None, 'Z', 'a', 'a '])
    for sql, state in [
            (f'SELECT id FROM {table} WHERE false ORDER BY s USING =', '42809'),
            (f'SELECT id FROM {table} WHERE false ORDER BY d USING >', '42883'),
            (f'SELECT id FROM {table} WHERE false ORDER BY s USING +', '42883'),
            (f'SELECT id FROM {table} ORDER BY id USING OPERATOR({schema}.>)', '42883'),
            (f'SELECT id FROM {table} ORDER BY id USING OPERATOR({schema}_missing.>)', '3F000'),
            (f'SELECT id FROM {table} ORDER BY 9 USING =', '42P10'),
            (f'SELECT id FROM {table} ORDER BY s USING > DESC', '42601')]:
        command('SAVEPOINT sort_error', 'SAVEPOINT')
        frames = wire.exchange(wire.parse(sql) + wire.packet(b'S'))
        assert [k for k, _ in frames] == [b'E', b'Z'], (sql, frames)
        assert wire.client.diagnostic_fields(frames[0][1])[b'C'] == state.encode(), (sql, frames)
        assert frames[-1] == (b'Z', b'E'), (sql, frames)
        command('ROLLBACK TO sort_error', 'ROLLBACK')
        command('RELEASE sort_error', 'RELEASE')
    for source in (table, view):
        for expr, result_type, labels in [
                ('COALESCE(d,d)', 'delivery', ['完成', '', None]),
                ('COALESCE(n,n)', 'nested', ['完成', '', None]),
                ('COALESCE(n,d,s)', 'step', ['完成', '', None]),
                ("COALESCE(d,'queued')", 'step', ['完成', '', 'queued']),
                ('CASE WHEN id=1 THEN d ELSE d END', 'delivery', ['完成', '', None])]:
            scalar(f'SELECT pg_typeof({expr})::text AS v FROM {source} ORDER BY id', [result_type] * 3)
            sql = f'SELECT {expr} AS v FROM {source} ORDER BY id'
            for fmt in (0, 1):
                frames = wire.exchange(wire.parse(sql) + wire.packet(b'D', b'S\0') +
                                       wire.bind(result_format=fmt) + wire.describe_portal() +
                                       wire.execute() + wire.packet(b'S'))
                assert [kind for kind, _ in frames] == [
                    b'1', b't', b'T', b'2', b'T', b'D', b'D', b'D', b'C', b'Z'], (sql, frames)
                for frame, format_code in [(frames[2], 0), (frames[4], fmt)]:
                    assert wire.client.row_description_fields([frame]) == [
                        (b'v', 0, 0, enum_oid, 4, -1, format_code)], (sql, frame)
                assert wire.client.data_row_values(frames) == [
                    [None if label is None else label.encode()] for label in labels], (sql, frames)
                assert frames[-2:] == [(b'C', b'SELECT 3\0'), (b'Z', b'T')]
    reject(f'SELECT COALESCE(d,b) FROM {table} LIMIT 0', '42846')
    reject(f'SELECT COALESCE(d,id) FROM {table} WHERE false', '42804')
    reject(f"SELECT COALESCE(d,'missing') FROM {table} WHERE false", '22P02')
    scalar(f'SELECT pg_typeof(COALESCE(q.d,q.d))::text AS v '
           f'FROM (SELECT id,d FROM {view}) q ORDER BY id', ['delivery'] * 3)

    domain_oid = int(wire.client.data_row_values(wire.send_statements(
        f"SELECT '{delivery}'::regtype::oid"))[0][0])
    for oid, expected_type in [(domain_oid, b'delivery'), (enum_oid, b'step')]:
        statement = b'fallback_' + expected_type
        sql = f'SELECT COALESCE($1,d) AS v, pg_typeof(COALESCE($1,d))::text AS t FROM {table} ORDER BY id'
        frames = wire.exchange(wire.parse(sql, statement, (oid,)) +
                               wire.packet(b'D', b'S' + statement + b'\0') + wire.packet(b'S'))
        assert [k for k, _ in frames] == [b'1', b't', b'T', b'Z'], frames
        assert frames[1][1] == b'\0\1' + oid.to_bytes(4, 'big'), frames
        fields = [(b'v', 0, 0, enum_oid, 4, -1, 0), (b't', 0, 0, 25, -1, -1, 0)]
        assert wire.client.row_description_fields(frames) == fields, frames
        for value in ('完成'.encode(), b'', None):
            frames = wire.exchange(wire.bind(statement, (value,), result_format=1) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            assert [k for k, _ in frames] == [b'2', b'T', b'D', b'D', b'D', b'C', b'Z'], frames
            assert wire.client.row_description_fields(frames) == [(*f[:-1], 1) for f in fields], frames
            values = [value] * 3 if value is not None else ['完成'.encode(), b'', None]
            assert wire.client.data_row_values(frames) == [[v, expected_type] for v in values], frames
            assert frames[-2:] == [(b'C', b'SELECT 3\0'), (b'Z', b'T')], frames

    command(f'CREATE DOMAIN {schema}.required_stage AS {nested} NOT NULL', 'CREATE DOMAIN')
    required_oid = int(wire.client.data_row_values(wire.send_statements(
        f"SELECT '{schema}.required_stage'::regtype::oid"))[0][0])
    archive_oid = int(wire.client.data_row_values(wire.send_statements(
        f"SELECT '{archive}'::regtype::oid"))[0][0])
    for name, oid in [(b'enum_input', enum_oid), (b'domain_input', domain_oid),
                      (b'required_input', required_oid)]:
        frames = wire.exchange(wire.parse('SELECT $1::text AS v', name, (oid,)) + wire.packet(b'S'))
        assert frames == [(b'1', b''), (b'Z', b'T')], frames
        for fmt in (0, 1):
            cases = [('完成'.encode(), None), (b'', None), (b'missing', '22P02'),
                     (b'x\x00', '22021'), (b'\xff', '22021'),
                     (None, '23502' if oid == required_oid else None)]
            for value, state in cases:
                if state:
                    command('SAVEPOINT enum_input', 'SAVEPOINT')
                response = wire.exchange(wire.bind(name, (value,), result_format=1, input_formats=(fmt,)) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b'S'))
                if state:
                    assert [k for k, _ in response] == [b'E', b'Z'], response
                    assert wire.client.diagnostic_fields(response[0][1])[b'C'] == state.encode(), response
                    assert response[-1] == (b'Z', b'E'), response
                    command('ROLLBACK TO enum_input', 'ROLLBACK')
                    command('RELEASE enum_input', 'RELEASE')
                else:
                    assert [k for k, _ in response] == [b'2', b'T', b'D', b'C', b'Z'], response
                    assert wire.client.data_row_values(response) == [[value]], response
                    assert response[-1] == (b'Z', b'T'), response

    # The second parameter uses a different enum with the same unqualified name.
    # A zero-row query must still receive both values using their declared types.
    frames = wire.exchange(wire.parse('SELECT 7 AS v WHERE false', b'unused_enums',
                                      (enum_oid, archive_oid)) + wire.packet(b'S'))
    assert frames == [(b'1', b''), (b'Z', b'T')], frames
    response = wire.exchange(wire.bind(b'unused_enums', (b'queued', b'archive-only'),
                                       input_formats=(0, 1)) + wire.execute() + wire.packet(b'S'))
    assert response == [(b'2', b''), (b'C', b'SELECT 0\0'), (b'Z', b'T')], response
    command('SAVEPOINT enum_input', 'SAVEPOINT')
    response = wire.exchange(wire.bind(b'unused_enums', (b'archive-only', b'queued'),
                                      input_formats=(1, 0)) + wire.packet(b'S'))
    assert [k for k, _ in response] == [b'E', b'Z'], response
    assert wire.client.diagnostic_fields(response[0][1])[b'C'] == b'22P02', response
    command('ROLLBACK TO enum_input', 'ROLLBACK')
    command('RELEASE enum_input', 'RELEASE')

    orders = schema + '.incoming_orders'
    command(f'CREATE TABLE {orders}(id integer PRIMARY KEY, s {schema}.required_stage)', 'CREATE TABLE')
    for stmt, sql, oids, formats, values, tag, rows in [
            (b'add_order', f'INSERT INTO {orders} VALUES ($1,$2)', (23, required_oid),
             (0, 1), (b'1', '完成'.encode()), b'INSERT 0 1', ['完成']),
            (b'change_order', f'UPDATE {orders} SET s=$1 WHERE id=$2', (required_oid, 23),
             (1, 0), (b'', b'1'), b'UPDATE 1', ['']),
            (b'delete_order', f'DELETE FROM {orders} WHERE s::{step}=$1', (enum_oid,),
             (1,), (b'',), b'DELETE 1', [])]:
        response = wire.exchange(wire.parse(sql, stmt, oids) +
                                 wire.bind(stmt, values, input_formats=formats) +
                                 wire.execute() + wire.packet(b'S'))
        assert response == [(b'1', b''), (b'2', b''), (b'C', tag + b'\0'), (b'Z', b'T')], response
        scalar(f'SELECT s::text AS v FROM {orders}', rows)

    command(f'CREATE DOMAIN {schema}.required_number AS integer NOT NULL', 'CREATE DOMAIN')
    command(f'CREATE TABLE {schema}.shipments(id int PRIMARY KEY, code {schema}.required_number)',
            'CREATE TABLE')
    command(f'INSERT INTO {schema}.shipments VALUES (2,7)', 'INSERT 0 1')
    joined = f'{table} j LEFT JOIN {schema}.shipments f ON j.id=f.id ORDER BY j.id'
    for expr in ('COALESCE(f.code,f.code)', 'CASE WHEN j.id=1 THEN f.code ELSE f.code END'):
        scalar(f'SELECT ({expr})::text AS v FROM {joined}', [None, '7', None])
        scalar(f'SELECT pg_typeof({expr})::text AS v FROM {joined}', ['required_number'] * 3)

    for name in ('stage_name', 'min'):
        for declaration, label in ((delivery, 'domain'), (step, 'enum'), (archive, 'archive')):
            command(f'CREATE FUNCTION {schema}.{name}(p {declaration}) RETURNS text LANGUAGE SQL '
                    f"AS $$ SELECT '{label}'::text $$", 'CREATE FUNCTION')
        for argument, label in [('d', 'domain'), ('s', 'enum'), ('b', 'archive'),
                                (f's::{delivery}', 'domain'), (f'd::{step}', 'enum'),
                                ('CASE WHEN id = 1 THEN d ELSE d END', 'domain'),
                                ('COALESCE(d,d)', 'domain'), ('n', 'enum')]:
            scalar(f'SELECT {schema}.{name}({argument}) AS v FROM {table} ORDER BY id', [label] * 3)
        scalar(f'SELECT {name}(d) AS v FROM {view} ORDER BY id', ['domain'] * 3)
        scalar(f'SELECT {name}(s) AS v FROM {table} WHERE false', [])

    function = schema + '.stage_name'
    reject(f'SELECT {function}(1::{step}) FROM {table} LIMIT 0', '42846')
    reject(f'SELECT {function}(b::{step}) FROM {table}', '42846')
    reject(f"SELECT {function}('other'::{step})", '22P02')
    reject(f'SELECT pg_catalog.min(d) FROM {table}', '42883')

    positive = schema + '.positive'
    required = schema + '.required'
    command(f'CREATE DOMAIN {positive} AS integer CHECK (VALUE > 0)', 'CREATE DOMAIN')
    command(f'CREATE DOMAIN {required} AS {positive} NOT NULL', 'CREATE DOMAIN')
    command(f'CREATE FUNCTION {schema}.quantity(p {required}) RETURNS text LANGUAGE plpgsql '
            'AS $$ BEGIN RETURN p::text; END $$', 'CREATE FUNCTION')
    scalar(f'SELECT {schema}.quantity(id) AS v FROM {table} ORDER BY id', ['1', '2', '3'])
    reject(f'SELECT {schema}.quantity(0)', '23514')
    reject(f'SELECT {schema}.quantity(NULL)', '23502')
    reject(f'SELECT {schema}.quantity(1::bigint)', '42883')

    # An empty result and a skipped CASE arm must not check an unused domain value.
    scalar(f'SELECT {schema}.quantity(0) AS v FROM {table} WHERE false', [])
    scalar(f"SELECT CASE WHEN false THEN {schema}.quantity(0) ELSE 'ok'::text END AS v", ['ok'])

    # Verify both the binary return representation and the declared result type.
    for language, body in [('sql', 'SELECT p'), ('plpgsql', 'BEGIN RETURN p; END')]:
        for typ, oid, width, samples in [
                ('smallint', 21, 2, [-32768, 32767]),
                ('integer', 23, 4, [-2147483648, 2147483647]),
                ('bigint', 20, 8, [-9223372036854775808, 9223372036854775807]),
                ('text', 25, -1, ['', '完成'])]:
            name = f'{schema}.return_{language}_{typ}'
            command(f'CREATE FUNCTION {name}(p {typ}) RETURNS {typ} LANGUAGE {language} AS $$ {body} $$',
                    'CREATE FUNCTION')
            for value in [*samples, None]:
                literal = 'NULL' if value is None else f"'{value}'"
                sql = f'SELECT {name}({literal}::{typ}) AS v'
                frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b'S'))
                assert [kind for kind, _ in frames] == [b'1', b'2', b'T', b'D', b'C', b'Z'], (sql, frames)
                assert wire.client.row_description_fields(frames) == [
                    (b'v', 0, 0, oid, width, -1, 1)], (sql, frames)
                expected = None
                if isinstance(value, str):
                    expected = value.encode()
                elif value is not None:
                    expected = value.to_bytes(width, 'big', signed=True)
                assert wire.client.data_row_values(frames) == [[expected]], (sql, frames)
                assert frames[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'T')], (sql, frames)

    pair = schema + '.pair'
    for declaration, label in ((f'{step},{positive}', 'by-status'),
                               (f'{delivery},integer', 'by-quantity')):
        command(f'CREATE FUNCTION {pair}({declaration}) RETURNS text LANGUAGE SQL '
                f"AS $$ SELECT '{label}'::text $$", 'CREATE FUNCTION')
    scalar(f'SELECT {pair}(d,id) AS v FROM {table} ORDER BY id', ['by-quantity'] * 3)
    reject(f'SELECT {pair}(s,id) FROM {table} LIMIT 0', '42725')

    for declaration, label in ((step, 'enum'), (delivery, 'domain'), (archive, 'archive')):
        oid = int(wire.client.data_row_values(wire.send_statements(
            f"SELECT '{declaration}'::regtype::oid"))[0][0])
        statement = (label + '_parameter').encode()
        frames = wire.exchange(wire.parse(f'SELECT {function}($1) AS v', statement, (oid,)) +
                               wire.packet(b'D', b'S' + statement + b'\0') + wire.packet(b'S'))
        assert [k for k, _ in frames] == [b'1', b't', b'T', b'Z'], frames
        assert frames[1][1] == b'\0\1' + oid.to_bytes(4, 'big'), frames
        for value in ('完成'.encode(), b'', None):
            frames = wire.exchange(wire.bind(statement, (value,), result_format=1) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b'S'))
            assert [k for k, _ in frames] == [b'2', b'T', b'D', b'C', b'Z'], frames
            assert wire.client.data_row_values(frames) == [[label.encode()]], frames
            assert frames[-1] == (b'Z', b'T')


def main():
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if sys.argv[1:] == ['--reference18']:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
        else:
            assert not sys.argv[1:]
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server['sock']
        wire = Wire(client, sock)
        wire.command('BEGIN', 'BEGIN', b'T')
        try:
            run(wire, 'order_status_' + uuid4().hex[:10])
        finally:
            wire.command('ROLLBACK', 'ROLLBACK')
    print('Domain function arguments passed')


if __name__ == '__main__':
    main()
