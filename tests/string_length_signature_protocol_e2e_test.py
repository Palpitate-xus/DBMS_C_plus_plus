#!/usr/bin/env python3
"""Length overloads bind before demand without changing text/byte/bit units."""
import importlib.util
from pathlib import Path
import socket
import struct
import sys
import uuid


def check_text_edges(client, sock, schema):
    from session_setting_functions_protocol_e2e_test import Wire

    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for name, start in (("left", True), ("right", False)):
            for value in ("", "aé中🙂", "a\u0301b ", "NULL"):
                for n in (-2147483648, -5, -2, -1, 0, 1, 2, 5, 2147483647):
                    # PostgreSQL 18.6 returns the whole input for RIGHT at INT_MIN.
                    if not start and n == -2147483648:
                        result = value
                    else:
                        result = value[:n] if start else value[-n:] if n else ""
                    wire.query(f"SELECT {name}('{value}',{n}) AS v",
                               rows=[(result,)], fields=[("v", 25)])
            for args in ("", "'a'", "'a',1,2", "1,1", "'a',true", "'a',1.1",
                         "'a',2::bigint", "'a',2147483648", "'a',-2147483649",
                         "NULL::boolean,NULL", "'a',NULL::text"):
                for suffix in ("", " WHERE false", f" FROM {schema}.empty_rows LIMIT 0"):
                    sql = f"SELECT pg_catalog.{name}({args}) AS v" + suffix
                    frames = wire.send_statements(sql)
                    wire.check(sql, frames, state="42883", tag=None)
                    assert not any(kind in (b"T", b"D") for kind, _ in frames), (sql, frames)
            wire.query(f"SELECT {name}('ab'::char(5),3::smallint) AS v",
                       rows=[("ab",)], fields=[("v", 25)])
            wire.query(f"SELECT {name}(NULL,1) AS a,{name}('x',NULL) AS b",
                       rows=[(None, None)], fields=[("a", 25), ("b", 25)])
            wire.query(f"SELECT {name}('xy','bad')", tag=None, state="22P02")
            wire.query(f"SELECT {name}('xy','2147483648')", tag=None, state="22003")
            wire.query(f"SELECT length({name}(upper('abc'),2)) AS n",
                       rows=[("2",)], fields=[("n", 23)])
            sql = f"SELECT {name}($1,$2) AS v"
            for n, expected in ((1, "中" if start else "b"),
                                (-2147483648, "" if start else "中ab")):
                frames = wire.exchange(wire.parse(sql, oids=(25, 23)) +
                                       wire.bind(arguments=("中ab".encode(), struct.pack("!i", n)),
                                                 input_formats=(1, 1), result_format=1) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                assert client.data_row_values(frames) == [[expected.encode()]], frames
                assert frames[-1] == (b"Z", b"I"), frames

    wire = Wire(client, sock)
    for name in ("left", "right"):
        wire.command(f'CREATE FUNCTION {schema}."{name}"(x integer,y integer) RETURNS integer '
                     'LANGUAGE SQL AS $$ SELECT x+y $$', "CREATE FUNCTION")
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for name in ("left", "right"):
            wire.query(f"SELECT abs({name}(3,4)) AS v", rows=[("7",)], fields=[("v", 23)])
            wire.query(f"SELECT {name}('abc',2) AS v", rows=[("ab" if name == "left" else "bc",)],
                       fields=[("v", 25)])
            wire.query(f"SELECT pg_catalog.{name}(3,4)", state="42883", tag=None)
            wire.query(f"SELECT length({name}({schema}.effect(),1)) AS n LIMIT 0",
                       tag="SELECT 0", fields=[("n", 23)])
    wire.query(f"SELECT nextval('{schema}.effects')", rows=[("2",)])
    print("Nested LEFT/RIGHT signatures passed", flush=True)


def check_string_transforms(client, sock, schema):
    from session_setting_functions_protocol_e2e_test import Wire

    signatures = (
        ("repeat", "3,4", "'ab',3", "ababab"),
        ("reverse", "123", "'aé中🙂'", "🙂中éa"),
        ("split_part", "1,2,3", "'a,b,c',',',-2", "b"),
        ("translate", "1,2,3", "'éabab中','aab','1'", "é11中"),
    )
    invalid = {
        "repeat": ("", "'a'", "'x',1,2", "3,4", "'x',2::bigint", "'x',2147483648",
                   "'x',NULL::boolean", "NULL::integer,2", "'x',1.5"),
        "reverse": ("", "'ab',1", "123", "true", "NULL::integer", "ARRAY[1]"),
        "split_part": ("", "'x',','", "'x',',',2,1", "1,2,3", "'x',2,1",
                       "'x',',',2::bigint", "'x',',',-2147483649", "'x',',',NULL::text"),
        "translate": ("", "'ab','a'", "'a','b','c','d'", "1,2,3",
                      "1,'1','x'", "'a',true,'x'", "'a','b',NULL::integer"),
    }
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for name, inputs in invalid.items():
            for args in inputs:
                for suffix in ("", " WHERE false", f" FROM {schema}.empty_rows LIMIT 0"):
                    sql = f"SELECT pg_catalog.{name}({args}) AS v" + suffix
                    frames = wire.send_statements(sql)
                    wire.check(sql, frames, state="42883", tag=None)
                    assert not any(k in (b"T", b"D") for k, _ in frames), (sql, frames)
        for name, _, valid, _ in signatures:
            for clause in (" OVER()", " FILTER (WHERE true)", " OVER() LIMIT 0"):
                wire.query(f"SELECT {name}({valid})" + clause, state="42809", tag=None)
        for expr, expected in (("repeat('a'::char(3),3::smallint)", "aaa"),
                               ("split_part('aaa','aa',-1)", "a"),
                               ("split_part('aaa','aa',-2)", ""),
                               ("split_part('a<>b<><>','<>',-3)", "b"),
                               ("split_part('x,y',',',-2147483648)", ""),
                               ("translate('éab🙂ba','aab','XYZ')", "éXZ🙂ZX"),
                               ("translate('éab🙂ba','aab','X')", "éX🙂X"),
                               ("translate('éêèé','éèé','12x')", "1ê21"),
                               ("reverse('a'::char(3))", "a"),
                               ("reverse(NULL)", None), ("repeat(NULL,1)", None),
                               ("split_part(NULL,',',0)", None), ("translate('x',NULL,'y')", None)):
            wire.value(expr, expected)
        for expr, state in (("repeat('','2x')", "22P02"),
                            ("repeat('x','2147483648')", "22003"),
                            ("split_part('x',',',0)", "22023"),
                            ("split_part('x',',','2x')", "22P02")):
            wire.query("SELECT " + expr, state=state, tag=None)
        wire.query("SELECT reverse('abc'::bytea) AS v", rows=[(r"\x636261",)], fields=[("v", 17)])

    wire = Wire(client, sock)
    for oid, value, expected in ((17, b"\x00\x80\xff", b"\xff\x80\x00"),
                                 (25, "a中é".encode(), "é中a".encode())):
        frames = wire.exchange(wire.parse("SELECT reverse($1) AS v", oids=(oid,)) +
                               wire.bind(arguments=(value,), input_formats=(1,), result_format=1) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert client.row_description_fields(frames) == [(b"v", 0, 0, oid, -1, -1, 1)], frames
        assert client.data_row_values(frames) == [[expected]], frames
        assert frames[-1] == (b"Z", b"I"), frames
    # Unlike the native projection API, SQL needs an explicit cast or
    # a real matching overload for a count stored in a bigint column.
    table = schema + ".counts"
    wire.command(f"CREATE TABLE {table}(id integer PRIMARY KEY, v text, n bigint)", "CREATE TABLE")
    wire.command(f"INSERT INTO {table} VALUES(1,'ab',3),(2,'a',2147483648),(3,'xy',NULL)", "INSERT 0 3")
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for expr in ("repeat(v,n)", "split_part(v,',',n)"):
            for suffix in ("", " WHERE id=1", " LIMIT 0"):
                wire.query(f"SELECT {expr} FROM {table}" + suffix, tag=None, state="42883")
        sql = f"SELECT repeat(v,n::integer) AS v FROM {table} WHERE id="
        wire.query(sql + "1", rows=[("ababab",)], fields=[("v", 25)])
        wire.query(sql + "2", state="22003", tag=None)
        wire.query(sql + "3", rows=[(None,)], fields=[("v", 25)])
    wire.command(f'CREATE FUNCTION {schema}."repeat"(x text,n bigint) RETURNS text '
                 'LANGUAGE SQL AS $$ SELECT x $$', "CREATE FUNCTION")
    for name, args, _, _ in signatures:
        params = ",".join(f"p{i} integer" for i in range(len(args.split(","))))
        wire.command(f'CREATE FUNCTION {schema}."{name}"({params}) RETURNS integer '
                     'LANGUAGE SQL IMMUTABLE AS $$ SELECT p0+1 $$', "CREATE FUNCTION")
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        wire.query(f"SELECT repeat(v,n) AS v FROM {table} ORDER BY id",
                   rows=[("ab",), ("a",), ("xy",)], fields=[("v", 25)], tag="SELECT 3")
        wire.query(f"SELECT pg_catalog.repeat(v,n) FROM {table}", state="42883", tag=None)
        wire.query(f"SELECT repeat(v,n::integer) AS v FROM {table} WHERE id=1",
                   rows=[("ababab",)], fields=[("v", 25)])
        for name, args, valid, expected in signatures:
            wire.query(f"SELECT abs({name}({args})) AS v",
                       rows=[(str(int(args.split(',')[0])+1),)], fields=[("v", 23)])
            wire.value(f"{name}({valid})", expected)
            wire.query(f"SELECT pg_catalog.{name}({args})", state="42883", tag=None)
        for expr in ("repeat({0},2)", "reverse({0})", "split_part({0},',',1)",
                     "translate({0},'a','x')"):
            sql = "SELECT length(" + expr.format(schema + ".effect()") + ") AS v LIMIT 0"
            wire.query(sql, tag="SELECT 0", fields=[("v", 23)])
    wire.query(f"SELECT nextval('{schema}.effects')", rows=[("3",)])
    print("String transform signatures passed", flush=True)


def check_scalar_selection(client, sock, schema):
    from session_setting_functions_protocol_e2e_test import Wire

    # Reject aggregate syntax after argument resolution, even for empty results.
    scalars = ("ascii('abc')", "chr(90)", "strpos('ab','b')", "starts_with('ab','b')",
               "octet_length('ab')", "char_length('ab')", "character_length('ab')",
               "bit_length('ab')", "btrim(' a ')", "rtrim(' x ')", "ltrim(' x ')",
               "initcap('hello world')", "abs(1)", "pi()", "log(100)", "sqrt(9)",
               "array_position(ARRAY[1,2],2)", "array_positions(ARRAY[1,2],2)")
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for suffix in ("", " LIMIT 0"):
            for expr in scalars:
                for clause in (" FILTER (WHERE true)", " OVER()"):
                    sql = "SELECT " + expr + clause + suffix
                    frames = wire.send_statements(sql)
                    wire.check(sql, frames, tag=None, state="42809")
                    assert not any(kind in (b"T", b"D") for kind, _ in frames), (sql, frames)
            for expr, state in (("initcap(2)", "42883"), ("initcap()", "42883"),
                                ("initcap(NULL::integer)", "42883"), ("initcap('a','b')", "42883"),
                                ("ascii(1) FILTER (WHERE true)", "42883"),
                                ("chr('bad') FILTER (WHERE true)", "42809"),
                                ("chr(1) FILTER (WHERE 1)", "42804"),
                                ("ascii('a') FILTER (WHERE missing)", "42703"),
                                ("sqrt(1::text)", "42883"), ("sqrt(1,2)", "42883"),
                                ("sqrt('bad') FILTER (WHERE true)", "42809")):
                wire.query("SELECT " + expr + suffix, tag=None, state=state)
        wire.value("initcap('hi THERE')", "Hi There")
        wire.value("initcap('a'::char(4))", "A")
        wire.value("initcap(NULL)", None)
        wire.query("SELECT count(*) FILTER (WHERE true) AS n", rows=[("1",)], fields=[("n", 20)])
        wire.query("SELECT row_number() OVER() AS n", rows=[("1",)], fields=[("n", 20)])
        wire.query(f"SELECT initcap({schema}.effect()) AS v LIMIT 0", tag="SELECT 0", fields=[("v", 25)])
    wire.query(f"SELECT nextval('{schema}.effects')", rows=[("4",)])

    # A matching text overload is hidden only when pg_catalog comes first.
    # Exact non-text overloads in later schemas can still beat implicit casts.
    for name, args, result in (("initcap", "v text", 101), ("initcap", "v integer", 102),
                               ("reverse", "v varchar", 103), ("repeat", "v text,n text", 104),
                               ("sqrt", "v integer", 105)):
        wire.command(f"CREATE FUNCTION {schema}.{name}({args}) RETURNS integer "
                     f"LANGUAGE SQL AS $$ SELECT {result} $$", "CREATE FUNCTION")
    for extended in (False, True):
        wire = Wire(client, sock, extended)
        for path, shadow in ((schema, False), (schema + ",pg_catalog", True),
                             ("pg_catalog," + schema, False)):
            wire.command("SET search_path=" + path, "SET")
            for expr, result, oid in (("initcap('ab')", "101" if shadow else "Ab", 23 if shadow else 25),
                                      ("initcap(NULL)", "101" if shadow else None, 23 if shadow else 25),
                                      ("initcap(1)", "102", 23), ("pg_catalog.initcap('ab')", "Ab", 25),
                                      ("reverse('ab'::varchar)", "103", 23), ("reverse('ab')", "ba", 25),
                                      ("repeat('x','2')", "104", 23), ("repeat('x',2)", "xx", 25),
                                      ("sqrt(4)", "105", 23), ("pg_catalog.sqrt(4)", "2", 701)):
                wire.query("SELECT " + expr + " AS v", rows=[(result,)], fields=[("v", oid)])
            wire.query("SELECT initcap(1) FILTER (WHERE true)", tag=None, state="42809")
    print("Scalar syntax and search path passed", flush=True)


def main():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location("length_signature_runner", root / "tests/compat/pg_diff_runner.py")
    r = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(r)
    c = r.load_protocol_client()
    reference = sys.argv[1:] == ["--reference18"]
    assert not sys.argv[1:] or reference
    server = None
    if reference:
        host, port, user, database, password = r._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=r.wire_timeout())
        c.startup_reference(sock, user, database, password)
        r.verify_reference_version(c, sock)
    else:
        server = r.start_ours(c)
        sock = server["sock"]
    schema = "length_signature_" + uuid.uuid4().hex[:12]
    checks, failures, created = 0, [], False
    names = ("char_length", "character_length", "octet_length", "bit_length")

    def record(label, good, result):
        nonlocal checks
        checks += 1
        if not good:
            failures.append((label, result))
            print("STRING_LENGTH_SIGNATURE_FAILURE", label, repr(result), flush=True)
        return good

    def query(sql, rows=None, state=None, oids=None):
        messages = c.simple_query(sock, sql)
        result = r.decode_wire_result(messages, include_types=True)
        good = result[1] == state and (rows is None or result[0] == rows)
        good = good and (oids is None or result[5] == oids) and messages[-1] == (b"Z", b"I")
        if state:
            good = good and not result[0] and result[4] is None
            good = good and sum(tag == b"E" for tag, _ in messages) == 1
            good = good and not any(tag in (b"T", b"D", b"C") for tag, _ in messages)
        return record(sql, good, result)

    def describe(sql, input_oid, state=None):
        parse = b"\0" + sql.encode() + b"\0" + struct.pack("!HI", 1, input_oid)
        sock.sendall(c.typed(b"P", parse) + c.typed(b"D", b"S\0") + c.typed(b"S"))
        messages = c.read_until_ready(sock)
        result = r.decode_wire_result(messages, include_types=True)
        good = result[1] == state and not result[0] and result[4] is None
        good = good and sum(tag == b"1" for tag, _ in messages) == (0 if state else 1)
        good = good and not any(tag in (b"D", b"C") for tag, _ in messages)
        if state:
            good = good and not any(tag == b"T" for tag, _ in messages)
        else:
            good = good and result[5] == [23]
        record("Parse/Describe " + str(input_oid) + " " + sql, good, result)

    try:
        assert query("CREATE SCHEMA " + schema)
        created = True
        assert query("CREATE TABLE " + schema + ".empty_rows(i INTEGER,t TEXT)")
        suffixes = ("", " FROM " + schema + ".empty_rows WHERE false", " FROM " + schema + ".empty_rows LIMIT 0")
        for name in names:
            invalid = ["", "'a','b'", "1", "NULL::integer", "true", "1.25::numeric", "NULL::uuid", "ARRAY[1]", "'2024-01-01'::date"]
            if name in names[:2]:
                invalid.extend(("B'101'", "'abc'::bytea", "NULL::bit varying"))
            for argument in invalid:
                expression = name + "(" + argument + ")"
                for suffix in suffixes:
                    query("SELECT " + expression + suffix, state="42883")
                    query("SELECT " + expression + " OVER()" + suffix, state="42883")
                query("SELECT CASE WHEN false THEN " + expression + " ELSE 0 END", state="42883")
                query("SELECT COALESCE(1," + expression + ")", state="42883")
            for suffix in suffixes[1:]:
                query("SELECT " + name + "(i)" + suffix, state="42883")
            query("SELECT pg_catalog." + name + "(1)", state="42883")
            query('SELECT "pg_catalog"."' + name + '"(1)', state="42883")
            query('SELECT pg_catalog."' + name.upper() + '"(\'abc\')', state="42883")
            query("SELECT " + name + "(missing => 'abc')", state="42883")
            query("SELECT " + name + "(missing) FROM " + schema + ".empty_rows LIMIT 0", state="42703")
            character = name in names[:2]
            positive = (
                ("'你好é'", "3" if character else "8" if name == "octet_length" else "64"),
                ("'é  '::text", "3" if character else "4" if name == "octet_length" else "32"),
                ("'é  '::varchar", "3" if character else "4" if name == "octet_length" else "32"),
                ("'é  '::character(3)", "1" if character else "4" if name == "octet_length" else "16"),
                ("'é  '::name", "3" if character else "4" if name == "octet_length" else "32"),
                ("''", "0"), ("NULL", None), ("NULL::text", None), ("NULL::character(4)", None))
            if not character:
                positive += (("B'101010101'", "2" if name == "octet_length" else "9"),
                             ("B''", "0"), ("'\\x610062'::bytea", "3" if name == "octet_length" else "24"),
                             ("NULL::bytea", None), ("NULL::bit varying", None))
            for argument, value in positive:
                expression = name + "(" + argument + ")"
                for suffix in suffixes:
                    query("SELECT " + expression + suffix, rows=[] if suffix else [[value]], oids=[23])
                query("SELECT " + expression + " OVER()", state="42809")
            query("SELECT pg_catalog." + name + "('你好é')", rows=[["3" if character else "8" if name == "octet_length" else "64"]], oids=[23])
            for input_oid in (0, 25, 19):
                describe("SELECT pg_catalog." + name + "($1)", input_oid)
            for input_oid in (23, 16, 1700):
                describe("SELECT pg_catalog." + name + "($1)", input_oid, "42883")
            for input_oid in (17, 1560):
                describe("SELECT pg_catalog." + name + "($1)", input_oid, "42883" if character else None)
            query("PREPARE length_bad(INTEGER) AS SELECT pg_catalog." + name + "($1)", state="42883")
            assert query("PREPARE length_good(TEXT) AS SELECT pg_catalog." + name + "($1)")
            query("EXECUTE length_good('你好é')", rows=[["3" if character else "8" if name == "octet_length" else "64"]], oids=[23])
            query("DEALLOCATE length_good")
        for name in names:
            assert query("CREATE FUNCTION " + schema + "." + name + "(i INTEGER) RETURNS INTEGER LANGUAGE SQL IMMUTABLE AS $$SELECT i+100$$")
        assert query("SET search_path=pg_catalog," + schema)
        for name in names:
            query("SELECT " + name + "(1)", rows=[["101"]], oids=[23])
            query("SELECT " + schema + "." + name + "(1)", rows=[["101"]], oids=[23])
            query("SELECT pg_catalog." + name + "(1)", state="42883")
            query("SELECT " + name + "(NULL::integer)", rows=[[None]], oids=[23])
            query("SELECT " + name + "('abc')", rows=[["24" if name == "bit_length" else "3"]], oids=[23])
            query("SELECT " + name + "(1) OVER()", state="42809")
            source = " FROM (SELECT 1::integer AS i,'abc'::text AS t)s"
            query("SELECT " + name + "(i)" + source, rows=[["101"]], oids=[23])
            query("SELECT abs(" + name + "(i))" + source, rows=[["101"]], oids=[23])
            query("SELECT " + name + "(i)" + source + " LIMIT 0", rows=[], oids=[23])
            query("SELECT " + name + "(t)" + source, rows=[["24" if name == "bit_length" else "3"]], oids=[23])
        assert query("CREATE SEQUENCE " + schema + ".effects")
        assert query("CREATE FUNCTION " + schema + ".effect() RETURNS TEXT LANGUAGE plpgsql VOLATILE AS $$BEGIN PERFORM nextval('" + schema + ".effects'); RETURN 'abc'; END;$$")
        for name in names:
            query("SELECT pg_catalog." + name + "(" + schema + ".effect()) FROM " + schema + ".empty_rows LIMIT 0", rows=[], oids=[23])
        query("SELECT nextval('" + schema + ".effects')", rows=[["1"]], oids=[20])
        print("STRING_LENGTH_SIGNATURE_COMPLETE", checks, "FAILURES", len(failures), flush=True)
        assert checks == 654 and not failures, failures
        check_text_edges(c, sock, schema)
        check_string_transforms(c, sock, schema)
        check_scalar_selection(c, sock, schema)
    finally:
        if created:
            c.simple_query(sock, "RESET search_path")
            c.simple_query(sock, "DROP SCHEMA " + schema + " CASCADE")
        if server:
            r.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
