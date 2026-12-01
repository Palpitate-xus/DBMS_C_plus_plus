#!/usr/bin/env python3
"""GROUP BY type equality keeps representative values and physical NULLs."""

import importlib.util
from pathlib import Path


def quoted_groups(client, sock):
    from array_binary_result_protocol_e2e_test import binary_array
    from session_setting_functions_protocol_e2e_test import Wire

    wire = Wire(client, sock)
    wire.command('CREATE TABLE shifts(a int,b int,"a+b" int,"Team code" int,n smallint)', 'CREATE TABLE')
    wire.command('INSERT INTO shifts VALUES (1,3,9,2,1),(1,4,9,2,4),(2,2,7,1,2),(1,4,7,NULL,NULL)',
                 'INSERT 0 4')

    def query(sql, fmt):
        if fmt is None:
            return wire.send_statements(sql)
        return wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                             wire.describe_portal() + wire.execute() + wire.packet(b"S"))

    def encode(value, width, fmt):
        if value is None:
            return None
        if isinstance(value, list):
            if fmt == 1:
                return binary_array(23, [encode(element, 4, fmt) for element in value])
            return ("{" + ",".join("NULL" if element is None else str(element) for element in value) + "}").encode()
        if fmt == 1 and isinstance(value, int):
            return value.to_bytes(width, "big", signed=True)
        return str(value).encode()

    def check(sql, fields, expected):
        for fmt in (None, 0, 1):
            messages = query(sql, fmt)
            assert not any(kind == b"E" for kind, _ in messages), (sql, messages)
            descriptor = [(f[0], f[3], f[4], f[6]) for f in client.row_description_fields(messages)]
            assert descriptor == [(name.encode(), oid, width, fmt or 0) for name, oid, width in fields]
            assert all(len(row) == len(fields) for row in expected)
            values = [[encode(value, field[2], fmt) for value, field in zip(row, fields)] for row in expected]
            assert client.data_row_values(messages) == values, (sql, messages)
            assert messages[-2:] == [(b"C", f"SELECT {len(expected)}".encode() + b"\0"), (b"Z", b"I")]

    wire.command('CREATE TABLE region_groups(region int,qty int)', 'CREATE TABLE')
    wire.command('CREATE TABLE coastal_groups(qty int,region int)', 'CREATE TABLE')
    wire.command('ALTER TABLE coastal_groups INHERIT region_groups', 'ALTER TABLE')
    wire.command('INSERT INTO region_groups VALUES(1,4),(NULL,5)', 'INSERT 0 2')
    wire.command('INSERT INTO coastal_groups(region,qty) VALUES(1,6),(2,7),(NULL,NULL)', 'INSERT 0 3')
    group_fields = [('region', 23, 4), ('count', 20, 8), ('sum', 20, 8)]
    check('SELECT region,count(*),sum(qty) FROM region_groups GROUP BY region ORDER BY region NULLS LAST',
          group_fields, [(1, 2, 10), (2, 1, 7), (None, 2, 5)])
    check('SELECT region,count(*),sum(qty) FROM ONLY region_groups GROUP BY region ORDER BY region NULLS LAST',
          group_fields, [(1, 1, 4), (None, 1, 5)])
    check('SELECT region,count(*),sum(qty) FROM region_groups GROUP BY region '
          'HAVING region=2 OR count(*)>1 ORDER BY region NULLS LAST',
          group_fields, [(1, 2, 10), (2, 1, 7), (None, 2, 5)])
    check('SELECT region,count(*),sum(qty) FROM region_groups GROUP BY ROLLUP(region) '
          'HAVING grouping(region)=1 OR region IS NULL ORDER BY count(*)',
          group_fields, [(None, 2, 5), (None, 5, 22)])
    check('SELECT r.region,count(*),sum(qty),grouping(region) AS level FROM region_groups r '
          'GROUP BY ROLLUP(r.region) ORDER BY GROUPING(r.region),r.region NULLS LAST',
          group_fields + [('level', 23, 4)], [(1, 2, 10, 0), (2, 1, 7, 0), (None, 2, 5, 0), (None, 5, 22, 1)])
    check('SELECT r.region,count(*),sum(qty) FROM region_groups r GROUP BY ROLLUP(r.region) '
          'ORDER BY GROUPING(r.region) DESC,r.region NULLS LAST LIMIT 2 OFFSET 1',
          group_fields, [(1, 2, 10), (2, 1, 7)])
    sql = ('SELECT region,count(*) FROM region_groups GROUP BY region '
           'HAVING sum(qty) > $1 AND count(*) FILTER (WHERE qty > $2) > 0 ORDER BY region NULLS LAST')
    for fmt in (0, 1):
        args = (b'5', b'5') if not fmt else (b'\x00\x00\x00\x05',) * 2
        messages = wire.exchange(wire.parse(sql, oids=(23, 23)) +
                                 wire.bind(arguments=args, input_formats=(fmt,), result_format=fmt) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert not any(kind == b"E" for kind, _ in messages), (sql, messages)
        assert client.data_row_values(messages) == [
            [encode(1, 4, fmt), encode(2, 8, fmt)],
            [encode(2, 4, fmt), encode(1, 8, fmt)],
        ], messages
        assert messages[-2:] == [(b"C", b"SELECT 2\0"), (b"Z", b"I")], messages
    wire.command('CREATE TABLE region_cutoff(region int,minimum int)', 'CREATE TABLE')
    wire.command('INSERT INTO region_cutoff VALUES(1,9),(2,8),(NULL,4)', 'INSERT 0 3')
    check('SELECT r.region,count(*),sum(qty) FROM region_groups r GROUP BY r.region '
          'HAVING sum(qty)>(SELECT minimum FROM region_cutoff c '
          'WHERE c.region IS NOT DISTINCT FROM r.region) ORDER BY r.region NULLS LAST',
          group_fields, [(1, 2, 10), (None, 2, 5)])
    check('SELECT r.region,count(*),sum(qty) FROM region_groups r GROUP BY r.region '
          'HAVING sum(qty)>ANY (SELECT minimum FROM region_cutoff c WHERE c.region=r.region) '
          'ORDER BY r.region', group_fields, [(1, 2, 10)])
    sql = ('SELECT r.region,count(*),sum(qty) FROM region_groups r GROUP BY r.region '
           'HAVING sum(qty)>(SELECT minimum+$1 FROM region_cutoff c '
           'WHERE c.region IS NOT DISTINCT FROM r.region) ORDER BY r.region NULLS LAST')
    for fmt in (0, 1):
        parse = wire.parse(sql, oids=(23,))
        for offset, expected in [(0, [(1, 2, 10), (None, 2, 5)]), (1, [])]:
            messages = wire.exchange(parse +
                                     wire.bind(arguments=(encode(offset, 4, fmt),), input_formats=(fmt,),
                                               result_format=fmt) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            parse = b""
            assert not any(kind == b"E" for kind, _ in messages), (sql, messages)
            assert [(f[0], f[3], f[4], f[6]) for f in client.row_description_fields(messages)] == [
                (name.encode(), oid, width, fmt) for name, oid, width in group_fields
            ], messages
            assert client.data_row_values(messages) == [
                [encode(value, field[2], fmt) for value, field in zip(row, group_fields)] for row in expected
            ], messages
            assert messages[-2:] == [(b"C", f"SELECT {len(expected)}".encode() + b"\0"),
                                    (b"Z", b"I")], messages
    wire.command('DROP TABLE region_cutoff', 'DROP TABLE')
    check('SELECT a+b AS calculated,"a+b" AS stored,count(*) FROM shifts '
          'GROUP BY a+b,"a+b" ORDER BY a+b,"a+b"',
          [('calculated', 23, 4), ('stored', 23, 4), ('count', 20, 8)],
          [(4, 7, 1), (4, 9, 1), (5, 7, 1), (5, 9, 1)])
    check('SELECT "Team code" AS dept,bit_or(n) AS mask FROM shifts GROUP BY dept ORDER BY dept DESC NULLS LAST',
          [('dept', 23, 4), ('mask', 21, 2)], [(2, 5), (1, 2), (None, None)])
    check('SELECT "a+b","a+b",sum(n) FROM shifts GROUP BY "a+b" ORDER BY "a+b"',
          [('a+b', 23, 4), ('a+b', 23, 4), ('sum', 20, 8)], [(7, 7, 2), (9, 9, 5)])
    for sql, state in [('SELECT "a+b",count(*) FROM shifts GROUP BY a+b', '42803'),
                       ('SELECT a AS b,count(*) FROM shifts GROUP BY b', '42803'),
                       ('SELECT a AS k,b AS k,count(*) FROM shifts GROUP BY k', '42702'),
                       ('SELECT a,count(*) FROM shifts GROUP BY 0', '42P10'),
                       ('SELECT a,count(*) FROM shifts GROUP BY 30', '42P10'),
                       ('SELECT sum(n) AS k FROM shifts GROUP BY k', '42803')]:
        for fmt in (None, 0, 1):
            messages = query(sql, fmt)
            states = [client.diagnostic_fields(data)[b"C"] for kind, data in messages if kind == b"E"]
            assert states == [state.encode()], (sql, messages)
            assert messages[-1] == (b"Z", b"I")
    wire.command('CREATE TABLE queues("Ticket" text COLLATE "C")', "CREATE TABLE")
    wire.command("INSERT INTO queues VALUES ('2'),('10'),('02'),('Alpha'),('alpha'),(NULL)", "INSERT 0 6")
    check('SELECT "Ticket",count(*) FROM queues GROUP BY "Ticket" ORDER BY "Ticket"',
          [('Ticket', 25, -1), ('count', 20, 8)],
          [(value, 1) for value in ("02", "10", "2", "Alpha", "alpha", None)])
    wire.command("DROP TABLE queues", "DROP TABLE")
    wire.command("DROP TABLE shifts", "DROP TABLE")
    wire.command('CREATE TABLE work(id int,team int,hours int,total int GENERATED ALWAYS AS (hours*2) VIRTUAL,'
                 'rate int GENERATED ALWAYS AS (12/hours) VIRTUAL)', 'CREATE TABLE')
    wire.command('INSERT INTO work(id,team,hours) VALUES(1,1,2),(2,1,0),(3,2,NULL),(4,2,3)', 'INSERT 0 4')
    check('SELECT total,count(*) FROM work GROUP BY total ORDER BY total',
          [('total', 23, 4), ('count', 20, 8)], [(0, 1), (4, 1), (6, 1), (None, 1)])
    check('SELECT team,sum(total),count(total) FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('sum', 20, 8), ('count', 20, 8)], [(1, 4, 2), (2, 6, 1)])
    check('SELECT team,sum(rate) FILTER (WHERE hours>0) FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('sum', 20, 8)], [(1, 6), (2, 4)])
    check('SELECT team,count(*) FILTER (WHERE w.total>3),count(*) FILTER (WHERE w.total IS NULL) '
          'FROM work AS w GROUP BY team ORDER BY team',
          [('team', 23, 4), ('count', 20, 8), ('count', 20, 8)], [(1, 1, 0), (2, 1, 1)])
    check('SELECT team,count(*) FILTER (WHERE total>3) FROM work GROUP BY team HAVING max(id)>2',
          [('team', 23, 4), ('count', 20, 8)], [(2, 1)])
    check('SELECT team,count(*) FILTER (WHERE (hours>0) IS NOT FALSE),'
          'count(*) FILTER (WHERE (hours>0) IS NOT TRUE) FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('count', 20, 8), ('count', 20, 8)], [(1, 1, 1), (2, 2, 1)])
    check('SELECT team,sum(rate) FILTER (WHERE total>3),bit_or(hours ORDER BY rate) FILTER (WHERE total>3) '
          'FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('sum', 20, 8), ('bit_or', 23, 4)], [(1, 6, 2), (2, 4, 3)])
    check('SELECT team,count(*) FILTER (WHERE total>3) FROM work GROUP BY ROLLUP(team) ORDER BY team',
          [('team', 23, 4), ('count', 20, 8)], [(1, 1), (2, 1), (None, 2)])
    check('SELECT team,array_agg(hours ORDER BY id) FILTER (WHERE total IS NULL) '
          'FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('array_agg', 1007, -1)], [(1, None), (2, [None])])
    for fmt in (None, 0, 1):
        for expression in ('sum(rate)', 'count(*) FILTER (WHERE rate>0)'):
            messages = query('SELECT team,' + expression + ' FROM work GROUP BY team', fmt)
            assert [client.diagnostic_fields(data)[b"C"] for kind, data in messages if kind == b"E"] == [b"22012"]
            assert not client.data_row_values(messages)
            assert messages[-1] == (b"Z", b"I")
        for operand, state in [('hours', b'42804'), ("'typo'", b'22P02')]:
            messages = query('SELECT team,count(*) FILTER (WHERE ' + operand + ' IS NOT FALSE) '
                             'FROM work GROUP BY team LIMIT 0', fmt)
            assert [client.diagnostic_fields(data)[b"C"] for kind, data in messages if kind == b"E"] == [state]
            assert not client.data_row_values(messages) and messages[-1] == (b"Z", b"I")
    wire.command('CREATE ROLE work_report_reader', 'CREATE ROLE')
    wire.command('GRANT SELECT (team) ON work TO work_report_reader', 'GRANT')
    wire.command('SET ROLE work_report_reader', 'SET')
    filtered = 'SELECT team,count(*) FILTER (WHERE total>3) FROM work GROUP BY team ORDER BY team'
    try:
        for fmt in (None, 0, 1):
            messages = query(filtered + ' LIMIT 0', fmt)
            assert [client.diagnostic_fields(data)[b"C"] for kind, data in messages if kind == b"E"] == [b"42501"]
            assert not client.data_row_values(messages) and messages[-1] == (b"Z", b"I")
    finally:
        wire.command('RESET ROLE', 'RESET')
    wire.command('GRANT SELECT (total) ON work TO work_report_reader', 'GRANT')
    wire.command('SET ROLE work_report_reader', 'SET')
    try:
        check(filtered, [('team', 23, 4), ('count', 20, 8)], [(1, 1), (2, 1)])
    finally:
        wire.command('RESET ROLE', 'RESET')
    wire.command('INSERT INTO work(id,team,hours) VALUES(5,1,2),(6,1,NULL)', 'INSERT 0 2')
    check('SELECT team,array_agg(id ORDER BY hours NULLS LAST,id DESC),'
          "string_agg(id::text,',' ORDER BY hours DESC NULLS FIRST,id) "
          'FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('array_agg', 1007, -1), ('string_agg', 25, -1)],
          [(1, [2, 5, 1, 6], '6,1,5,2'), (2, [4, 3], '3,4')])
    check('SELECT team,count(*) FILTER (WHERE hours BETWEEN 0 AND 1 OR hours IS NULL),'
          'count(*) FILTER (WHERE 1<hours AND hours<=2) FROM work GROUP BY team ORDER BY team',
          [('team', 23, 4), ('count', 20, 8), ('count', 20, 8)], [(1, 2, 2), (2, 1, 0)])
    wire.command('DROP TABLE work', 'DROP TABLE')
    wire.command('DROP ROLE work_report_reader', 'DROP ROLE')
    wire.command('CREATE TABLE labels(id int,r int,"R" int GENERATED ALWAYS AS (id*2) VIRTUAL)', 'CREATE TABLE')
    wire.command('INSERT INTO labels(id,r) VALUES(1,9),(2,9),(3,1)', 'INSERT 0 3')
    check('SELECT r+1 AS k,count(*) FROM labels GROUP BY r+1 ORDER BY k',
          [('k', 23, 4), ('count', 20, 8)], [(2, 1), (10, 2)])
    check('SELECT "R"+1 AS k,count(*) FROM labels GROUP BY "R"+1 ORDER BY k',
          [('k', 23, 4), ('count', 20, 8)], [(3, 1), (5, 1), (7, 1)])
    wire.command('DROP TABLE labels', 'DROP TABLE')


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "typed_group_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return rows

    try:
        query("CREATE TABLE typed_group (v NUMERIC,t TEXT);")
        query("INSERT INTO typed_group VALUES (0.50,'0.50'),(0.500,'0.500'),"
              "(2.00,''),(NULL,'NULL'),(NULL,NULL);")
        assert query("SELECT v,count(*) FROM typed_group GROUP BY v ORDER BY v;") == [["0.50", "2"], ["2.00", "1"], [None, "2"]]
        assert query("SELECT t,count(*) FROM typed_group GROUP BY t ORDER BY t;") == [["", "1"], ["0.50", "1"], ["0.500", "1"], ["NULL", "1"], [None, "1"]]
        assert query("SELECT v,count(*) FROM typed_group GROUP BY v HAVING count(*)=2 ORDER BY v;") == [["0.50", "2"], [None, "2"]]
        assert query("SELECT v,count(*) FROM typed_group GROUP BY GROUPING SETS ((v),()) ORDER BY count(*),v;") == [["2.00", "1"], ["0.50", "2"], [None, "2"], [None, "5"]]
        quoted_groups(client, server["sock"])
        assert query("SELECT 42;") == [["42"]]
        print("[TYPED GROUP KEY PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
