#!/usr/bin/env python3
"""Check Parse, Bind and Execute separately against PostgreSQL 18.6."""
import json
import struct
import subprocess
import sys
from pathlib import Path

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def check_portals():
    review = Review('PREPARED_PROJECTION')
    client, sock = review.client, review.sock

    def exchange(packet, kinds, error=None, ready=b'T'):
        sock.sendall(packet + client.typed(b'S'))
        messages = client.read_until_ready(sock)
        assert b''.join(k for k, _ in messages) == kinds, messages
        states = [client.diagnostic_fields(body)[b'C'] for k, body in messages if k == b'E']
        assert states == ([] if error is None else [error]), messages
        assert messages[-1] == (b'Z', ready), messages
        return messages

    def command(sql, ready=b'T'):
        messages = client.simple_query(sock, sql)
        assert [kind for kind, _ in messages] == [b'C', b'Z'], (sql, messages)
        assert messages[-1] == (b'Z', ready), messages

    def parse():
        statement = b'projection\0SELECT factorial($1) AS v\0' + struct.pack('!HI', 1, 23)
        exchange(client.typed(b'P', statement), b'1Z')

    def bind(name, value, reject=False):
        raw = str(value).encode()
        payload = name + b'\0projection\0' + struct.pack('!HHi', 0, 1, len(raw)) + raw + b'\0\0'
        packet = client.typed(b'B', payload) + client.typed(b'D', b'P' + name + b'\0')
        if reject:
            exchange(packet, b'EZ', b'22003', b'E')
        else:
            messages = exchange(packet, b'2TZ')
            assert client.row_description_fields(messages)[0][3:] == (1700, -1, -1, 0), messages

    def execute(name, value):
        packet = client.typed(b'E', name + bytes(5))
        if value is None:
            exchange(packet, b'EZ', b'22003', b'E')
        else:
            messages = exchange(packet, b'DCZ')
            raw = str(value).encode()
            assert messages[0][1] == struct.pack('!Hi', 1, len(raw)) + raw
            assert messages[1][1] == b'SELECT 1\0'

    try:
        command('BEGIN')
        parse()
        command('SAVEPOINT recover')
        # Failed planning must not warm the statement.
        for _ in range(6):
            bind(b'', -1, reject=True)
            command('ROLLBACK TO SAVEPOINT recover')
        for i in range(5):
            bind(b'', 3)
            execute(b'', 6)
        # Generic execution owns a separate input frame for each portal.
        bind(b'first', 4)
        bind(b'second', 5)
        execute(b'second', 120)
        execute(b'first', 24)
        bind(b'', -1)
        execute(b'', None)
        command('ROLLBACK TO SAVEPOINT recover')
        # Reusing a name after Close must start with a fresh custom plan.
        exchange(client.typed(b'C', b'Sprojection\0'), b'3Z')
        parse()
        bind(b'', -1, reject=True)
        command('ROLLBACK', b'I')
    finally:
        review.close()
    print('Prepared projection portal lifecycle passed.')


def check_demand():
    review = Review('PROJECTION_DEMAND')
    w = Wire(review.client, review.sock)

    def exchange(packet, kinds, state=None, **expect):
        messages = w.exchange(packet + w.packet(b'S'))
        assert b''.join(k for k, _ in messages) == kinds, messages
        error = [review.client.diagnostic_fields(data)[b'C'].decode() for k, data in messages if k == b'E']
        assert error == ([] if state is None else [state]), messages
        assert messages[-1] == (b'Z', b'I'), messages
        if expect:
            w.check('projection', messages, state=state, **expect)

    try:
        def projection(sql):
            return w.parse(sql) + w.bind() + w.describe_portal() + w.execute()

        # An unknown string must be valid input for its declared integer type
        # before the statement exists, even when no row can be returned.
        for expr, state in (("'abcd'::int", '22P02'), ("CAST('bad' AS smallint)", '22P02'),
                            ("'2147483648'::integer", '22003'),
                            ("'2147483648'::integer WHERE false", '22003')):
            exchange(projection('SELECT ' + expr), b'EZ', state, tag=None)
        exchange(projection("SELECT '2147483648'::bigint AS v"), b'12TDCZ',
                 rows=[('2147483648',)], fields=[('v', 20)])

        # Planning an immutable expression precedes row-count checks and
        # scanning the derived table. A valid projection can be described.
        for suffix in ('FROM (SELECT 1) t', 'FROM (SELECT 1 WHERE false) t',
                       'LIMIT -1', 'OFFSET -1', 'LIMIT 0', 'LIMIT -99'):
            exchange(projection('SELECT 1/0 ' + suffix), b'1EZ', '22012', tag=None)
        for suffix, state in (('LIMIT -1', '2201W'), ('OFFSET -1', '2201X'),
                              ('LIMIT -2 OFFSET -1', '2201X'), ('LIMIT -1 OFFSET 0', '2201W'),
                              ('LIMIT 0 OFFSET -2', '2201X')):
            exchange(projection('SELECT 1 AS v ' + suffix), b'12TEZ', state,
                     tag=None, fields=[('v', 23)])
        for suffix in ('FROM (SELECT 1) AS t', 'LIMIT 1'):
            exchange(projection('SELECT 1 AS v ' + suffix), b'12TDCZ', rows=[('1',)], fields=[('v', 23)])
        exchange(projection('SELECT 0 AS v LIMIT 0'), b'12TCZ', tag='SELECT 0', fields=[('v', 23)])

        for i, suffix in enumerate((' LIMIT 0', ' WHERE false', ' LIMIT 1', ' OFFSET 1')):
            name = f'division{i}'.encode()
            exchange(w.parse('SELECT 1/$1' + suffix, name, (23,)), b'1Z')
            for _ in range(5):
                exchange(w.bind(name, [b'1']) + w.describe_portal() + w.execute(),
                         b'2TDCZ' if i == 2 else b'2TCZ')
            packet = w.bind(name, [b'0']) + w.describe_portal() + w.execute()
            if i < 2:
                exchange(packet, b'2TCZ', tag='SELECT 0')
            else:
                exchange(packet, b'2TEZ', '22012', tag=None)
        for expression, state in [('1/0, now()', '22012'), ('CAST(1/0 AS integer)', '22012'),
                                  ('coalesce(NULL,1/0)', '22012'), ('ARRAY[1/0]', '22012'),
                                  ('1/1, 0::numeric ^ (-1)', '2201F')]:
            exchange(w.parse('SELECT ' + expression) + w.bind(), b'1EZ', state)
        for suffix in ('', ' WHERE false', ' LIMIT 0'):
            packet = (w.parse('SELECT $1::interval / 2' + suffix, oids=(25,)) +
                      w.bind(arguments=(b'bad',)) + w.describe_portal() + w.execute())
            if suffix:
                exchange(packet, b'12TCZ', tag='SELECT 0')
            else:
                exchange(packet, b'12TEZ', '22007', tag=None)
        w.command('CREATE SEQUENCE phase_seq', 'CREATE SEQUENCE')
        w.query("SELECT nextval('phase_seq')", rows=[('1',)])
        w.command('CREATE SCHEMA phase_schema', 'CREATE SCHEMA')
        w.command("CREATE DOMAIN phase_schema.int4 AS integer CHECK (nextval('phase_seq')>0)", 'CREATE DOMAIN')
        w.command('SET search_path=phase_schema,pg_catalog,public', 'SET')
        for expression in ('3::int4 / 1', 'abs(3::int4)', 'ARRAY[3::int4]'):
            exchange(w.parse('SELECT ' + expression) + w.bind(), b'12Z')
            w.query("SELECT currval('phase_seq')", rows=[('1',)])
        exchange(w.parse("SELECT nextval('phase_seq'),1/0") + w.bind(), b'1EZ', '22012')
        w.query("SELECT currval('phase_seq')", rows=[('1',)])
    finally:
        review.close()
    print('Prepared projection demand passed.')


def main():
    compat = Path(__file__).resolve().parent / 'compat'
    expected = json.loads((compat / 'bind_planning_phase_pg18_expected.json').read_text())
    assert expected['referenceVersion'] == '18.6'
    assert len(expected['observations']) == expected['observedControls'] == 15
    output = subprocess.run(
        [sys.executable, '-B', str(compat / 'bind_planning_phase_observer.py'), *sys.argv[1:]],
        check=True, text=True, stdout=subprocess.PIPE,
    ).stdout.splitlines()
    observations = [json.loads(line.split(' ', 1)[1]) for line in output
                    if line.startswith('BIND_PHASE_OBSERVATION ')]
    assert len(observations) == len(expected['observations']), len(observations)
    for observed, reference in zip(observations, expected['observations']):
        # This includes nextval() checks before and after Bind, the optional
        # Execute and the failed transaction state on a planning error.
        assert observed == reference, (reference['label'], observed, reference)
    print('All 15 prepared statement phase checks passed.')
    check_portals()
    check_demand()


if __name__ == '__main__':
    main()
