"""Global aggregate children retain actual typed inputs and query ownership."""
import importlib.util
import socket
import sys
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location('global_aggregate_runner', root / 'tests/compat/pg_diff_runner.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = '--reference18' in sys.argv
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password=password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    failures = []
    checked = 0

    def check(sql, rows=None, oids=None, state=None):
        nonlocal checked
        checked += 1
        if reference and state is not None:
            assert runner.decode_wire_result(client.simple_query(sock, 'SAVEPOINT aggregate_error'))[1] is None
        result = runner.decode_wire_result(client.simple_query(sock, sql), include_types=True)
        valid = result[1] == state
        if rows is not None:
            valid = valid and result[0] == rows and result[4] == 'SELECT ' + str(len(rows))
        if oids is not None:
            valid = valid and result[5] == oids
        if state is not None:
            valid = valid and result[0] == [] and result[4] is None
        print('GLOBAL_AGGREGATE', sql, result, 'pass=', valid, flush=True)
        if not valid:
            failures.append((sql, result, rows, oids, state))
        if reference and state is not None:
            assert runner.decode_wire_result(client.simple_query(sock, 'ROLLBACK TO aggregate_error'))[1] is None
            assert runner.decode_wire_result(client.simple_query(sock, 'RELEASE aggregate_error'))[1] is None

    try:
        if reference:
            check('BEGIN')
        check('CREATE SCHEMA extrema_values')
        check("CREATE TYPE extrema_values.job_status AS ENUM ('queued','working','done')")
        check('CREATE TABLE job_updates(s extrema_values.job_status)')
        check("INSERT INTO job_updates VALUES ('working'),('done'),(NULL),('queued'),('done')")
        oid_result = runner.decode_wire_result(client.simple_query(
            sock, "SELECT 'extrema_values.job_status'::regtype::oid"))
        assert oid_result[1] is None and len(oid_result[0]) == 1, oid_result
        status_oid = int(oid_result[0][0][0])
        for query in ('min(s),max(s)', 'min(DISTINCT s),max(DISTINCT s ORDER BY s DESC)'):
            check('SELECT ' + query + ' FROM job_updates', [['queued', 'done']], [status_oid]*2)
            check('SELECT ' + query + ' FROM job_updates WHERE false', [[None, None]], [status_oid]*2)
        check('CREATE DOMAIN extrema_values.delivery_status AS extrema_values.job_status')
        check('CREATE TABLE deliveries(d extrema_values.delivery_status)')
        for suffix in ('', ' WHERE false', ' LIMIT 0'):
            check('SELECT min(d) FROM deliveries' + suffix, state='42883')
        check('SELECT max(DISTINCT d) FROM deliveries', state='42883')
        check('SELECT min(CASE WHEN true THEN d ELSE d END) FROM deliveries', state='42883')
        check('SELECT max(COALESCE(d,d)) FROM deliveries', state='42883')
        check('SELECT max(CAST(NULL AS extrema_values.delivery_status)) FROM deliveries', state='42883')
        check('SELECT max((SELECT d)) FROM deliveries', state='42883')
        check("INSERT INTO deliveries VALUES ('done'),('queued'),(NULL),('queued')")
        check('SELECT min(d::extrema_values.job_status),max(CAST(d AS extrema_values.job_status)) FROM deliveries',
              [['queued','done']], [status_oid, status_oid])
        check('SELECT min((SELECT s)) FROM job_updates', [['queued']], [status_oid])
        check('SELECT count(*) FROM deliveries WHERE d=d', state='42883')
        check('SELECT count(*) FROM deliveries WHERE d IS DISTINCT FROM NULL', [['3']], [20])
        check('CREATE SEQUENCE enum_sort_calls')
        check("SELECT min(s ORDER BY nextval('enum_sort_calls')) FROM job_updates", [['queued']], [status_oid])
        check("SELECT currval('enum_sort_calls')", [['5']], [20])
        check("SELECT min(d ORDER BY nextval('enum_sort_calls')) FROM deliveries", state='42883')
        check("SELECT currval('enum_sort_calls')", [['5']], [20])
        check('CREATE TABLE aggregate_child_rows(id INT,v NUMERIC(20,2),b BOOL,t TEXT)')
        check("INSERT INTO aggregate_child_rows VALUES(1,10,true,'NULL'),(2,20,false,''),(3,NULL,NULL,NULL),(4,10,true,'z')")
        admission_cases = [
            ('SELECT count(*)+1 AS n FROM aggregate_child_rows', [['5']], [20]),
            ('SELECT count(*),count(v),sum(id) FROM aggregate_child_rows', [['4','3','10']], [20,20,20]),
            ('SELECT count(*) FROM (SELECT id FROM aggregate_child_rows WHERE id<=2) AS d', [['2']], [20]),
            ('SELECT sum(id) FROM (SELECT id FROM aggregate_child_rows WHERE id<=2) AS d', [['3']], [20]),
            ('SELECT count(*) FROM (SELECT id FROM aggregate_child_rows WHERE false) AS d', [['0']], [20]),
            ('SELECT sum(id) FROM (SELECT id FROM aggregate_child_rows WHERE false) AS d', [[None]], [20]),
            ('SELECT count(*),count(r.v) FROM aggregate_child_rows r LEFT JOIN (SELECT 1 AS id) q ON r.id=q.id', [['4','3']], [20,20]),
            ('SELECT count(*) FROM aggregate_child_rows a INNER JOIN aggregate_child_rows b ON a.id=b.id WHERE a.id<=2', [['2']], [20]),
            ('SELECT count(*)+count(v) FROM aggregate_child_rows', [['7']], [20]),
            ('SELECT sum(id)+1 FROM aggregate_child_rows', [['11']], [20]),
            ('SELECT count(*) FROM (VALUES(1),(2),(NULL)) AS d(id)', [['3']], [20]),
            ('SELECT count(id),sum(id) FROM (VALUES(1),(2),(NULL)) AS d(id)', [['2','3']], [20,20]),
        ]
        assert len(admission_cases) == 12
        for sql, rows, oids in admission_cases:
            check(sql, rows, oids)
        print('GLOBAL_AGGREGATE_TOP_LEVEL_ADMISSION_COMPLETE', len(admission_cases), flush=True)
        for expression, rows, oids in [
            ('count(*)', [['4']], [20]),
            ('count(v)', [['3']], [20]),
            ('count(DISTINCT v)', [['2']], [20]),
            ('sum(v)', [['40.00']], [1700]),
            ('sum(DISTINCT v)', [['30.00']], [1700]),
            ('avg(v)', [['13.3333333333333333']], [1700]),
            ('min(t)', [['']], [25]),
            ('max(t)', [['z']], [25]),
            ('bool_and(b)', [['f']], [16]),
            ('bool_or(b)', [['t']], [16]),
            ('every(b)', [['f']], [16]),
            ('count(*) FILTER(WHERE b)', [['2']], [20]),
            ('sum(v) FILTER(WHERE b)', [['20.00']], [1700]),
            ('count(DISTINCT t)', [['3']], [20]),
            ('sum(v*2)', [['80.00']], [1700]),
        ]:
            check('SELECT (SELECT ' + expression + ' FROM aggregate_child_rows) AS value', rows, oids)
        check('SELECT (SELECT count(*) FROM aggregate_child_rows WHERE false),(SELECT sum(v) FROM aggregate_child_rows WHERE false)', [['0', None]], [20,1700])
        check('SELECT (SELECT count(*)+count(v) FROM aggregate_child_rows)', [['7']], [20])
        check('SELECT (SELECT count(*) FROM aggregate_child_rows HAVING count(*)>4)', [[None]], [20])
        check('SELECT (SELECT count(*) FROM aggregate_child_rows HAVING count(*)=4)', [['4']], [20])
        check('SELECT r.id,(SELECT count(*) FROM aggregate_child_rows q WHERE q.id<=r.id) AS n FROM aggregate_child_rows r ORDER BY r.id', [['1','1'],['2','2'],['3','3'],['4','4']], [23,20])
        check('SELECT (WITH q AS(VALUES(1),(2)) SELECT count(*) FROM q)', [['2']], [20])
        check('CREATE TABLE aggregate_integers(i integer, s smallint)')
        check('INSERT INTO aggregate_integers VALUES (2147483647,32767),(2147483647,32767),(-2,-3),(NULL,NULL)')
        check('SELECT sum(i),sum(s),count(i) FROM aggregate_integers',
              [['4294967292','65531','3']], [20,20,20])
        check('SELECT sum(i) FILTER (WHERE s<0),sum(i) FILTER (WHERE s IS NULL) FROM aggregate_integers',
              [['-2',None]], [20,20])
        check('SELECT sum(DISTINCT s),sum(i ORDER BY s) FROM aggregate_integers',
              [['32764','4294967292']], [20,20])
        check('SELECT sum(9223372036854775807::bigint) FROM aggregate_integers',
              [['36893488147419103228']], [1700])
        # Each standalone aggregate must bind its real argument even when
        # COUNT or SUM is absent from the target list.
        check('CREATE TABLE distinct_amounts(id integer, cents bigint)')
        check('INSERT INTO distinct_amounts VALUES (1,2),(2,2),(3,10),(4,-2),(5,NULL)')
        check('SELECT avg(DISTINCT cents) FROM distinct_amounts',
              [['3.3333333333333333']], [1700])
        check('SELECT avg(DISTINCT cents) AS mean FROM distinct_amounts ORDER BY mean',
              [['3.3333333333333333']], [1700])
        check('SELECT DISTINCT avg(DISTINCT cents) AS mean FROM distinct_amounts',
              [['3.3333333333333333']], [1700])
        check('SELECT min(DISTINCT cents) FROM distinct_amounts', [['-2']], [20])
        check('SELECT max(DISTINCT cents) FROM distinct_amounts', [['10']], [20])
        check('SELECT avg(DISTINCT cents) FILTER (WHERE id<=2) FROM distinct_amounts',
              [['2.0000000000000000']], [1700])
        check('SELECT avg(DISTINCT cents) FROM distinct_amounts WHERE cents IS NULL',
              [[None]], [1700])
        check('SELECT count(DISTINCT x) FROM (VALUES (9007199254740992::bigint),'
              '(9007199254740993::bigint),(9007199254740992::bigint),(NULL)) AS d(x)',
              [['2']], [20])
        check('SELECT avg(DISTINCT cents ORDER BY cents DESC NULLS LAST) FROM distinct_amounts',
              [['3.3333333333333333']], [1700])
        check('SELECT min(DISTINCT cents ORDER BY cents), max(cents ORDER BY id DESC), '
              'bool_and(cents>0 ORDER BY id), bool_or(cents>0 ORDER BY id), every(cents>0 ORDER BY id) '
              'FROM distinct_amounts', [['-2', '10', 'f', 't', 'f']], [20, 20, 16, 16, 16])
        check('SELECT avg(DISTINCT cents ORDER BY id) FROM distinct_amounts LIMIT 0', state='42P10')
        check('SELECT avg(cents ORDER BY 1/(id-2)) FROM distinct_amounts', state='22012')
        check('SELECT avg(cents ORDER BY 1/(id-2)) FILTER (WHERE id<>2) FROM distinct_amounts',
              [['3.3333333333333333']], [1700])
        check('CREATE SCHEMA ordered_functions')
        check('CREATE FUNCTION ordered_functions.avg(n bigint) RETURNS bigint LANGUAGE sql '
              'IMMUTABLE AS $$ SELECT n+1 $$')
        check('SELECT ordered_functions.avg(2::bigint)', [['3']], [20])
        check('SELECT ordered_functions.avg(cents ORDER BY id) FROM distinct_amounts', state='42809')
        check('CREATE TABLE distinct_limits(n bigint)')
        check('INSERT INTO distinct_limits VALUES (-9223372036854775808),(-9223372036854775807),'
              '(9223372036854775807),(9223372036854775806),(9223372036854775806)')
        for predicate, total, average in [
            ('n < 0', '-18446744073709551615', '-9223372036854775808'),
            ('n > 0', '18446744073709551613', '9223372036854775807'),
            ('true', '-2', '-0.50000000000000000000'),
        ]:
            check('SELECT sum(DISTINCT n), avg(DISTINCT n) FROM distinct_limits WHERE ' + predicate,
                  [[total, average]], [1700, 1700])
        check('CREATE SEQUENCE aggregate_child_effects')
        check("SELECT nextval('aggregate_child_effects')", [['1']], [20])
        check("SELECT (SELECT count(nextval('aggregate_child_effects')) FROM aggregate_child_rows WHERE false)", [['0']], [20])
        check("SELECT (SELECT count(nextval('aggregate_child_effects')) FILTER(WHERE false) FROM aggregate_child_rows)", [['0']], [20])
        check("SELECT currval('aggregate_child_effects')", [['1']], [20])
        check("SELECT (SELECT count(nextval('aggregate_child_effects')) FROM aggregate_child_rows)", [['4']], [20])
        check("SELECT currval('aggregate_child_effects')", [['5']], [20])
        check("SELECT (SELECT CASE WHEN true THEN 1 ELSE sum(nextval('aggregate_child_effects')) END FROM aggregate_child_rows) AS value", [['1']], [1700])
        check("SELECT currval('aggregate_child_effects')", [['5']], [20])
        check('SELECT (SELECT CASE WHEN false THEN sum(1/0) ELSE 1 END FROM aggregate_child_rows) AS value', [['1']], [20])
        check("SELECT EXISTS(SELECT sum(nextval('aggregate_child_effects')) FROM aggregate_child_rows)", [['t']], [16])
        check("SELECT currval('aggregate_child_effects')", [['9']], [20])
        check("SELECT EXISTS(SELECT sum(nextval('aggregate_child_effects')) FROM aggregate_child_rows HAVING count(*)>0)", [['t']], [16])
        check("SELECT currval('aggregate_child_effects')", [['13']], [20])
        check('SELECT EXISTS(SELECT sum(v) FROM aggregate_child_rows WHERE false)', [['t']], [16])
        for expression, rows, oids in [
            ("min('aa'::VARCHAR)", [['aa']], [25]),
            ("min('aa'::NAME)", [['aa']], [25]),
            ("min('a'::\"char\")", [['a']], [25]),
            ("min('10.2.3.0/24'::CIDR)", [['10.2.3.0/24']], [869]),
            ('min(ARRAY[2,1])', [['{2,1}']], [1007]),
            ("min(ROW(1,'a'))", [['(1,a)']], [2249]),
            ('min(NULL)', [[None]], [25]),
        ]:
            check('SELECT (SELECT ' + expression + ') AS value', rows, oids)
        for expression in ["min('{}'::JSON)", "min('{}'::JSONB)", "min(B'01')",
                           "min('00000000-0000-0000-0000-000000000000'::UUID)"]:
            check('SELECT (SELECT ' + expression + ' WHERE false)', state='42883')
        check("SELECT (SELECT count(nextval('aggregate_child_effects')) FROM aggregate_child_rows LIMIT 0)", [[None]], [20])
        check("SELECT currval('aggregate_child_effects')", [['13']], [20])
        check('SELECT (SELECT sum(t) FROM aggregate_child_rows WHERE false)', state='42883')
        check('SELECT (SELECT id+count(*) FROM aggregate_child_rows)', state='42803')
        check('SELECT (SELECT count(count(*)) FROM aggregate_child_rows)', state='42803')
        check('SELECT (SELECT count(*) FROM aggregate_child_rows WHERE count(*)>0)', state='42803')
        print('GLOBAL_AGGREGATE_COMPLETE', checked, 'FAILED', len(failures), failures, flush=True)
        assert not failures, failures
    finally:
        if reference:
            try:
                client.simple_query(sock, 'ROLLBACK')
            finally:
                sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
