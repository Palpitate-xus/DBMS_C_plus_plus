#!/usr/bin/env python3
"""Verify counts and stored reductions through both query protocols."""

from contextlib import ExitStack
from decimal import Decimal
import json
import re
import socket
from struct import pack
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


def check_counts(wire, *, check_plan):
    client = wire.client
    wire.command("CREATE TABLE count_events(id integer PRIMARY KEY, addr inet, amount numeric, "
                 "active boolean, note text, tags integer[])", "CREATE TABLE")
    totals = ("SELECT count(*) AS rows, count(addr) AS addresses, count(amount) AS amounts, "
              "count(active) AS flags, count(note) AS notes, count(tags) AS arrays FROM count_events")

    def counts(sql, expected, ready=b"I"):
        for binary in (False, True):
            if binary:
                frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                values = [pack("!q", v) for v in expected]
            else:
                frames = wire.send_statements(sql)
                values = [str(v).encode() for v in expected]
            assert client.data_row_values(frames) == [values], (sql, frames)
            fields = client.row_description_fields(frames)
            assert [(f[3], f[4], f[6]) for f in fields] == [(20, 8, int(binary))] * len(values)
            assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", ready)]

    counts(totals, [0] * 6)
    wire.command("INSERT INTO count_events VALUES (1,'127.0.0.1',0,false,'','{}'),"
                 "(2,NULL,NULL,NULL,'NULL','{NULL}'),(3,'::1',2.5,true,NULL,NULL),"
                 "(4,NULL,NULL,false,NULL,NULL)", "INSERT 0 4")
    counts(totals, [4, 2, 2, 3, 2, 2])
    counts("SELECT count(addr) FILTER (WHERE id >= 2),count(note) FILTER (WHERE active IS NULL) "
           "FROM count_events", [1, 1])
    missing_addresses = "SELECT count(addr),count(*) FROM count_events WHERE addr IS NULL"
    counts(missing_addresses, [0, 2])
    counts("SELECT count(tags) FILTER (WHERE tags IS NOT NULL),count(*) FILTER (WHERE tags IS NULL) "
           "FROM count_events", [2, 2])
    counts("SELECT count(addr) FROM count_events WHERE id+1 >= 3", [1])
    if check_plan:
        for sql in (totals, missing_addresses, "SELECT count(*) FROM count_events"):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in client.data_row_values(frames)]
            assert any("StoredCount" in line for line in plan), plan
            assert all("retainedInputRows" not in line for line in plan), plan

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE count_events SET addr='::1' WHERE id=2", "UPDATE 1", b"T")
    wire.command("DELETE FROM count_events WHERE id=1", "DELETE 1", b"T")
    counts(totals, [3, 2, 1, 2, 1, 1], b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    counts(totals, [4, 2, 2, 3, 2, 2])
    wire.command("CREATE TABLE count_virtual(id integer, addr inet, "
                 "q integer GENERATED ALWAYS AS (10/id) VIRTUAL)", "CREATE TABLE")
    wire.command("INSERT INTO count_virtual(id,addr) VALUES (0,NULL),(2,'::1')", "INSERT 0 2")
    counts("SELECT count(*),count(addr) FROM count_virtual", [2, 1])
    wire.query("SELECT count(q) FROM count_virtual", state="22012", tag=None)


def check_integer_reductions(wire, peer, *, check_plan):
    table = "stored_integer_rows"
    totals = ("SELECT count(*) AS n,sum(i) AS total,min(s) AS low,max(i) AS high "
              f"FROM {table}")
    fields = [("n", 20), ("total", 20), ("low", 21), ("high", 23)]
    wire.command(f'CREATE TABLE {table}(id integer PRIMARY KEY,note text COLLATE "C",s smallint,i integer,b bigint)',
                 "CREATE TABLE")
    wire.query(totals, rows=[("0", None, None, None)], fields=fields)
    wire.command(f"""INSERT INTO {table} VALUES
        (1,repeat('stored text',2000),-32768,2147483647,'9223372036854775807'),
        (2,'tag',32767,2147483647,'9223372036854775807'),
        (3,'tag',4,-2,-2),(4,NULL,NULL,NULL,NULL),
        (5,'last',NULL,NULL,'-9223372036854775808')""", "INSERT 0 5")
    initial = ("5", "4294967292", "-32768", "2147483647")
    wire.query(totals, rows=[initial], fields=fields)
    wire.query(f"""SELECT sum(b) FILTER (WHERE b>0) AS wide,min(b) AS low,
        sum(i) FILTER (WHERE i IS NULL) AS missing FROM {table}""",
        rows=[("18446744073709551614", "-9223372036854775808", None)],
        fields=[("wide", 1700), ("low", 20), ("missing", 20)])
    wire.query(totals + " WHERE note='tag'", rows=[("2", "2147483645", "4", "2147483647")],
               fields=fields)
    wire.query(totals + " WHERE i IS NULL AND i>0", rows=[("0", None, None, None)], fields=fields)
    average = wire.send_statements(f"SELECT avg(s) AS mean FROM {table}")
    row = wire.client.data_row_values(average)
    assert len(row) == 1 and Decimal(row[0][0].decode()) == 1, average
    wire.check("integer mean", average, rows=[(row[0][0].decode(),)], fields=[("mean", 1700)])
    frames = wire.exchange(wire.parse(totals) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(frames) == [[pack(fmt, int(value))
        for fmt, value in zip(("!q", "!q", "!h", "!i"), initial)]], frames
    described = wire.client.row_description_fields(frames)
    assert [(f[0].decode(), f[3], f[6]) for f in described] == [(n, oid, 1) for n, oid in fields]
    assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    # These calls must work on their own, without a SUM or COUNT target
    # causing the frontend to prepare the whole query for them.
    for expression, oid, fmt, expected in [
            ("min(s)", 21, "!h", -32768), ("max(i)", 23, "!i", 2147483647),
            ("max(b)", 20, "!q", 9223372036854775807)]:
        query = f"SELECT {expression} AS answer FROM {table}"
        frames = wire.exchange(wire.parse(query) + wire.bind(result_format=1) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(frames) == [[pack(fmt, expected)]], frames
        assert [(f[0].decode(), f[3], f[6]) for f in wire.client.row_description_fields(frames)] == [
            ("answer", oid, 1)]
        assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    if check_plan:
        for statement in (totals, totals + " WHERE i < 10", totals + " WHERE note='tag'"):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + statement)
            plan = [r[0].decode() for r in wire.client.data_row_values(frames)]
            assert any("StoredIntegerAggregate" in line for line in plan), plan
            assert all("Materialize" not in line for line in plan), plan

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command(f"UPDATE {table} SET i=-9 WHERE id=2", "UPDATE 1", b"T")
    wire.query(totals, rows=[("5", "2147483636", "-32768", "2147483647")], fields=fields, ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(totals, rows=[initial], fields=fields)

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(totals, rows=[initial], fields=fields, ready=b"T")
    single = f"SELECT min(i) AS low FROM {table} WHERE id>=2"
    wire.query(single, fields=[("low", 23)], rows=[("-2",)], ready=b"T")
    peer.command(f"UPDATE {table} SET i=-9 WHERE id=2", "UPDATE 1")
    wire.query(totals, rows=[initial], fields=fields, ready=b"T")
    wire.query(single, fields=[("low", 23)], rows=[("-2",)], ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(single, fields=[("low", 23)], rows=[("-9",)])
    wire.query(totals, rows=[("5", "2147483636", "-32768", "2147483647")], fields=fields)

    wire.command("CREATE ROLE stored_aggregate_reader", "CREATE ROLE")
    wire.command(f"GRANT SELECT ON {table} TO stored_aggregate_reader", "GRANT")
    wire.command(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command(f"CREATE POLICY aggregate_visibility ON {table} FOR SELECT USING (id=3)", "CREATE POLICY")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(totals, rows=[("1", "-2", "4", "-2")], fields=fields)
    wire.query(f"SELECT min(s) AS low FROM {table}", fields=[("low", 21)], rows=[("4",)])
    wire.query(f"SELECT max(b) AS high FROM {table}", fields=[("high", 20)], rows=[("-2",)])
    wire.query(f"SELECT avg(i) AS mean FROM {table}", fields=[("mean", 1700)], rows=[("-2.0000000000000000",)])
    wire.command("RESET ROLE", "RESET")


def check_text_reductions(wire, peer, *, check_plan):
    wire.command(
        "CREATE TABLE stored_lengths (id int PRIMARY KEY,note text,other varchar(64),unused text)",
        "CREATE TABLE",
    )
    query = """SELECT count(*) AS n,count(length(note)) AS present,
        sum(length(note)) AS characters,sum(octet_length(note)) AS bytes,
        min(char_length(note)) AS shortest,max(character_length(note)) AS longest,
        sum(length(other)) AS other_length FROM stored_lengths"""
    fields = [("n", 20), ("present", 20), ("characters", 20), ("bytes", 20),
              ("shortest", 23), ("longest", 23), ("other_length", 20)]
    wire.query(query, rows=[("0", "0", None, None, None, None, None)], fields=fields)
    wire.command("""INSERT INTO stored_lengths VALUES
        (1,'','',repeat('unselected',3000)),
        (2,'é汉🙂','é ',NULL),(3,NULL,NULL,NULL),
        (4,repeat('汉🙂',3000),'__TOAST__777',repeat('ignored',3000)),
        (5,'__TOAST__42',NULL,NULL)""", "INSERT 0 5")
    initial = ("5", "4", "6014", "21020", "0", "6000", "14")
    wire.query(query, rows=[initial], fields=fields)
    wire.query(query + " WHERE note IS NULL",
               rows=[("1", "0", None, None, None, None, None)], fields=fields)
    wire.query("""SELECT sum(length(note)) FILTER (WHERE id>2) AS chars,
        sum(octet_length(note)) FILTER (WHERE id=2) AS bytes
        FROM stored_lengths WHERE id<=4""", rows=[("6000", "9")],
        fields=[("chars", 20), ("bytes", 20)])
    mean = wire.send_statements("SELECT avg(length(note)) AS mean FROM stored_lengths WHERE id>=4")
    value = wire.client.data_row_values(mean)
    assert len(value) == 1 and Decimal(value[0][0].decode()) == Decimal("3005.5"), mean
    wire.check("mean text length", mean, rows=[(value[0][0].decode(),)], fields=[("mean", 1700)])

    frames = wire.exchange(wire.parse(query) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(frames) == [[pack(fmt, int(value))
        for fmt, value in zip(("!q", "!q", "!q", "!q", "!i", "!i", "!q"), initial)]], frames
    assert [(f[0].decode(), f[3], f[6]) for f in wire.client.row_description_fields(frames)] == [
        (name, oid, 1) for name, oid in fields
    ]
    assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    wire.command("CREATE SCHEMA length_override", "CREATE SCHEMA")
    wire.command("CREATE FUNCTION length_override.length(text) RETURNS integer "
                 "LANGUAGE sql IMMUTABLE AS $$ SELECT 41 $$", "CREATE FUNCTION")
    overridden = "SELECT sum(length_override.length(note)) AS total FROM stored_lengths"
    wire.query(overridden, rows=[("205",)], fields=[("total", 20)])
    wire.command("SET search_path TO length_override,pg_catalog,public", "SET")
    wire.query("SELECT sum(length(note)) AS total FROM stored_lengths",
               rows=[("205",)], fields=[("total", 20)])
    wire.query("SELECT sum(pg_catalog.length(note)) AS total FROM stored_lengths",
               rows=[("6014",)], fields=[("total", 20)])
    wire.command("RESET search_path", "RESET")
    wire.command("CREATE TABLE nontext_lengths (pad character(3),data bytea)", "CREATE TABLE")
    wire.command("INSERT INTO nontext_lengths VALUES ('x',decode('00ff','hex'))", "INSERT 0 1")
    nontext = """SELECT sum(length(pad)) AS chars,sum(octet_length(pad)) AS bytes,
        sum(length(data)) AS blob_bytes FROM nontext_lengths"""
    wire.query(nontext, rows=[("1", "3", "2")],
               fields=[("chars", 20), ("bytes", 20), ("blob_bytes", 20)])

    if check_plan:
        for sql in (query, query + " WHERE id>1", overridden, nontext):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in wire.client.data_row_values(frames)]
            uses_stored = any("StoredTextLengthAggregate" in line for line in plan)
            assert uses_stored == sql.startswith(query), plan
            if uses_stored:
                assert all("Materialize" not in line for line in plan), plan

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(query, rows=[initial], fields=fields, ready=b"T")
    peer.command("UPDATE stored_lengths SET note='éé' WHERE id=2", "UPDATE 1")
    wire.query(query, rows=[initial], fields=fields, ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(query, rows=[("5", "4", "6013", "21015", "0", "6000", "14")], fields=fields)
    wire.command("GRANT SELECT ON stored_lengths TO stored_aggregate_reader", "GRANT")
    wire.command("ALTER TABLE stored_lengths ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command("CREATE POLICY length_visibility ON stored_lengths FOR SELECT USING (id=2)", "CREATE POLICY")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(query, rows=[("1", "1", "2", "4", "2", "2", "2")], fields=fields)
    wire.command("RESET ROLE", "RESET")


def check_integer_expressions(wire, peer, *, check_plan):
    table = "stored_arithmetic"
    wire.command(f"CREATE TABLE {table}(id integer,note text,s smallint,i integer,b bigint)",
                 "CREATE TABLE")
    query = (f"SELECT count(*) AS rows,count(s*i) AS inputs,sum(s*i) AS total,"
             f"sum(s+b) AS wide,min(s-s) AS low,max(i+2) AS high,max(b-3) AS big,"
             f"sum((i*2+s)/3) AS nested,sum(i%3) AS rem,max(-s) AS neg,"
             f"sum(s::bigint*i) AS widened FROM {table} WHERE id<5")
    fields = [("rows", 20), ("inputs", 20), ("total", 20), ("wide", 1700), ("low", 21),
              ("high", 23), ("big", 20), ("nested", 20), ("rem", 20), ("neg", 21), ("widened", 1700)]
    wire.query(query, rows=[("0", "0") + (None,) * 9], fields=fields)
    wire.command(f"""INSERT INTO {table} VALUES
        (1,repeat('text',5000),3,7,10),(2,'chosen',-2,-5,20),
        (3,'chosen',NULL,8,30),(4,NULL,4,NULL,NULL),
        (5,'high',32767,2147483647,9223372036854775807),
        (6,'low',-32768,-2147483648,-9223372036854775808),
        (7,'partial',NULL,2147483647,-1),(8,'empty',NULL,NULL,0)""", "INSERT 0 8")
    initial = ("4", "2", "31", "31", "0", "10", "27", "1", "1", "2", "31")
    wire.query(query, rows=[initial], fields=fields)
    filtered = (f"SELECT count(*) AS rows, sum(i*i) FILTER (WHERE id<5) AS total,"
                f"sum(i/(id-5)) FILTER (WHERE id=1) AS divided FROM {table}")
    wire.query(filtered, rows=[("8", "138", "-1")], fields=[("rows", 20), ("total", 20), ("divided", 20)])
    wire.query(f"SELECT sum(s*i) AS total FROM {table} WHERE note='chosen'", rows=[("10",)],
               fields=[("total", 20)])
    wire.query(f"SELECT sum(i/0) AS total FROM {table} WHERE id=8", rows=[(None,)], fields=[("total", 20)])
    wire.query(f"SELECT sum(b % -1) AS total FROM {table} WHERE id=6", rows=[("0",)], fields=[("total", 1700)])
    wire.query(f"SELECT sum(b+0) AS total FROM {table} WHERE id=6", rows=[("-9223372036854775808",)],
               fields=[("total", 1700)])
    wire.query(f"SELECT sum(CAST(i AS smallint)) AS total FROM {table} WHERE id<5", rows=[("10",)],
               fields=[("total", 20)])
    average = f"SELECT avg(s*i) AS mean FROM {table} WHERE id<5"
    frames = wire.send_statements(average)
    [[mean]] = wire.client.data_row_values(frames)
    assert Decimal(mean.decode()) == Decimal("15.5"), frames
    wire.check(average, frames, rows=[(mean.decode(),)], fields=[("mean", 1700)])
    for expression, row_id, state in (
            ("s+s", 5, "22003"), ("s-s-s-s", 6, "22003"), ("-s", 6, "22003"),
            ("i*2", 5, "22003"), ("(i+1)::bigint", 5, "22003"), ("i::smallint", 5, "22003"),
            ("b+1", 5, "22003"), ("b / -1", 6, "22003"), ("i/(id-5)", 5, "22012"),
            ("i%(id-5)", 5, "22012"), ("s+i*2", 7, "22003"), ("i*2+s", 7, "22003")):
        wire.query(f"SELECT count({expression}) FROM {table} WHERE id={row_id}", state=state, tag=None)
    sql = f"SELECT max(s-s) AS total FROM {table} WHERE id=1"
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(frames) == [[pack("!h", 0)]], frames
    assert [(f[3], f[4], f[6]) for f in wire.client.row_description_fields(frames)] == [(21, 2, 1)], frames

    sql = f"SELECT sum(i+$1) AS total FROM {table} WHERE id<5"
    name = b"integer_arithmetic"
    assert [kind for kind, _ in wire.exchange(wire.parse(sql, name, (23,)) + wire.packet(b"S"))] == [b"1", b"Z"]
    for argument, expected in ((pack("!i", 2), "16"), (pack("!i", -2), "4"), (None, None)):
        frames = wire.exchange(wire.bind(name, (argument,), input_formats=(1,)) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        wire.check(sql, frames, rows=[(expected,)], fields=[("total", 20)])

    fallback = f"SELECT sum(CASE WHEN id<5 THEN s*i END) AS total FROM {table}"
    wire.query(fallback, rows=[("31",)], fields=[("total", 20)])
    if check_plan:
        for sql in (query, filtered, fallback):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in wire.client.data_row_values(frames)]
            assert any("StoredIntegerAggregate" in line for line in plan) == (sql != fallback), plan
            if sql != fallback:
                assert all("Materialize" not in line for line in plan), plan

    simple = f"SELECT sum(s*i) AS total FROM {table} WHERE id<5"
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(simple, rows=[("31",)], fields=[("total", 20)], ready=b"T")
    peer.command(f"UPDATE {table} SET i=1 WHERE id=1", "UPDATE 1")
    wire.query(simple, rows=[("31",)], fields=[("total", 20)], ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(simple, rows=[("13",)], fields=[("total", 20)])
    wire.command(f"GRANT SELECT (id,s,i) ON {table} TO stored_aggregate_reader", "GRANT")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(simple, rows=[("13",)], fields=[("total", 20)])
    wire.query(f"SELECT sum(b+i) FROM {table}", state="42501", tag=None)
    wire.command("RESET ROLE", "RESET")
    wire.command(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command(f"CREATE POLICY expression_visibility ON {table} FOR SELECT USING (id=2)", "CREATE POLICY")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(simple, rows=[("10",)], fields=[("total", 20)])
    wire.query(f"SELECT sum(b+i) FROM {table}", state="42501", tag=None)
    wire.command("RESET ROLE", "RESET")


def check_grouped_projection(wire, peer, *, check_plan):
    table = "stored_group_orders"
    wire.command(f"CREATE TABLE {table}(id integer,shop smallint,qty integer,price bigint,note text)", "CREATE TABLE")
    query = (f"SELECT shop,count(*) AS n,sum(qty*price) AS total FROM {table} "
             "GROUP BY shop ORDER BY shop NULLS LAST")
    fields = [("shop", 21), ("n", 20), ("total", 1700)]
    wire.query(query, rows=[], fields=fields, tag="SELECT 0")
    wire.command(f"""INSERT INTO {table} VALUES
        (1,-32768,2,7,repeat('long',5000)),(2,-32768,NULL,9,NULL),
        (3,32767,3,10,'abc'),(4,NULL,5,11,NULL),
        (5,NULL,7,12,'aa'),(6,32767,-1,13,'x')""", "INSERT 0 6")
    initial = [("-32768", "2", "14"), ("32767", "2", "17"), (None, "2", "139")]
    wire.query(query, rows=initial, fields=fields, tag="SELECT 3")
    filtered = query.replace("GROUP BY", "WHERE id>1 GROUP BY")
    wire.query(filtered, rows=[("-32768", "1", None), *initial[1:]], fields=fields, tag="SELECT 3")
    pair = (f"SELECT shop,qty%2 AS parity,count(*) AS n,sum(qty+0) AS total FROM {table} WHERE id>1 "
            "GROUP BY 1,2 ORDER BY 1 NULLS LAST,2 NULLS LAST")
    wire.query(pair, rows=[("-32768", None, "1", None), ("32767", "-1", "1", "-1"),
                           ("32767", "1", "1", "3"), (None, "1", "2", "12")],
               fields=[("shop", 21), ("parity", 23), ("n", 20), ("total", 20)], tag="SELECT 4")
    wire.query(f"SELECT shop,sum(qty*2147483647) FROM {table} WHERE id=1 GROUP BY shop", state="22003", tag=None)
    distinct = (f"SELECT shop AS store,count(DISTINCT qty) AS n,sum(qty+0) FILTER (WHERE price<12) AS total FROM {table} "
                "GROUP BY 1 HAVING count(*)=2 ORDER BY 1 NULLS LAST")
    wire.query(distinct, rows=[("-32768", "1", "2"), ("32767", "2", "3"), (None, "2", "5")],
               fields=[("store", 21), ("n", 20), ("total", 20)], tag="SELECT 3")
    rollup = (f"SELECT shop,grouping(shop) AS g,sum(qty+0) AS total FROM {table} "
              "GROUP BY ROLLUP(shop) ORDER BY g,shop NULLS LAST")
    wire.query(rollup, rows=[("-32768", "0", "2"), ("32767", "0", "2"), (None, "0", "12"), (None, "1", "16")],
               fields=[("shop", 21), ("g", 23), ("total", 20)], tag="SELECT 4")
    text = (f"SELECT shop,count(*) AS n,sum(octet_length(note)) AS total FROM {table} "
            "GROUP BY shop ORDER BY shop NULLS LAST")
    wire.query(text, rows=[("-32768", "2", "20000"), ("32767", "2", "4"), (None, "2", "2")],
               fields=[("shop", 21), ("n", 20), ("total", 20)], tag="SELECT 3")
    direct = query.replace("qty*price", "qty")
    wire.query(direct, rows=[("-32768", "2", "2"), ("32767", "2", "2"), (None, "2", "12")],
               fields=[("shop", 21), ("n", 20), ("total", 20)], tag="SELECT 3")
    bound = (f"SELECT shop,sum(qty*$1) AS total FROM {table} WHERE id<5 "
             "GROUP BY shop ORDER BY shop NULLS LAST")
    name = b"grouped_parameter"
    assert [kind for kind, _ in wire.exchange(wire.parse(bound, name, (23,)) + wire.packet(b"S"))] == [b"1", b"Z"]
    for factor in (2, -3):
        frames = wire.exchange(wire.bind(name, (pack("!i", factor),), result_format=1, input_formats=(1,)) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        expected = [[None if shop is None else pack("!h", shop), pack("!q", qty*factor)]
                    for shop, qty in ((-32768, 2), (32767, 3), (None, 5))]
        assert wire.client.data_row_values(frames) == expected, (bound, frames)
        assert [(f[3], f[4], f[6]) for f in wire.client.row_description_fields(frames)] == [(21, 2, 1), (20, 8, 1)]
        assert frames[-2:] == [(b"C", b"SELECT 3\0"), (b"Z", b"I")]

    wire.command("SET work_mem='64kB'", "SET")
    wire.command("CREATE TABLE stored_group_spill(k bigint,qty integer,note text)", "CREATE TABLE")
    wire.command("""INSERT INTO stored_group_spill
        SELECT CASE WHEN i%17=0 THEN NULL ELSE i::bigint*4294967296 END,i,''
        FROM generate_series(-320,319) AS g(i)""", "INSERT 0 640")
    many = "SELECT k,count(*) AS n,sum(qty+0) AS total FROM stored_group_spill GROUP BY k ORDER BY k NULLS LAST"
    nulls = [i for i in range(-320, 320) if i % 17 == 0]
    expected = [(str(i * 4294967296), "1", str(i)) for i in range(-320, 320) if i % 17 != 0]
    expected.append((None, str(len(nulls)), str(sum(nulls))))
    wire.query(many, rows=expected, fields=[("k", 20), ("n", 20), ("total", 20)], tag=f"SELECT {len(expected)}")
    if check_plan:
        def group_plan(sql):
            frames = wire.send_statements("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + sql)
            [[raw]] = wire.client.data_row_values(frames)
            plan = json.loads(raw)["plan"]
            while plan["nodeType"] not in ("TypedGroupAggregate", "GroupAggregate", "ParallelGroupAggregate"):
                [plan] = plan["children"]
            return plan

        for sql in (query, filtered, pair, distinct, rollup):
            plan = group_plan(sql)
            assert plan.get("groupInput") == "selected integer columns", (sql, plan)
        assert "groupInput" not in group_plan(text)
        assert group_plan(direct)["nodeType"] != "TypedGroupAggregate"
        spilled = group_plan(many)
        assert spilled.get("groupInput") == "selected integer columns", spilled
        assert int(spilled["groupSpilledRows"]) > 0 and int(spilled["groupBatches"]) > 1, spilled
    wire.command("RESET work_mem", "RESET")

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(query, rows=initial, fields=fields, tag="SELECT 3", ready=b"T")
    peer.command(f"UPDATE {table} SET qty=4 WHERE id=1", "UPDATE 1")
    wire.query(query, rows=initial, fields=fields, tag="SELECT 3", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    updated = [("-32768", "2", "28"), *initial[1:]]
    wire.query(query, rows=updated, fields=fields, tag="SELECT 3")
    wire.command(f"GRANT SELECT (shop,qty,price) ON {table} TO stored_aggregate_reader", "GRANT")
    wire.command(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command(f"CREATE POLICY group_visibility ON {table} FOR SELECT USING (id=1)", "CREATE POLICY")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(query, rows=[("-32768", "1", "28")], fields=fields, tag="SELECT 1")
    wire.query(text, state="42501", tag=None)
    wire.command("RESET ROLE", "RESET")


def check_primary_ranges(wire, peer, *, check_plan):
    wire.command("CREATE TABLE range_items(id integer PRIMARY KEY, qty integer, label text)", "CREATE TABLE")
    for start in range(0, 2048, 128):
        rows = ",".join(f"({i},{i if i % 7 else 'NULL'},'part-{i}')" for i in range(start, start + 128))
        wire.command("INSERT INTO range_items VALUES " + rows, "INSERT 0 128")
    wire.command("ANALYZE range_items", "ANALYZE")
    narrow = "SELECT count(*) AS n FROM range_items WHERE id BETWEEN 424 AND 450"
    point = "SELECT count(label) AS n FROM range_items WHERE id=425"
    wide = "SELECT count(*) AS n FROM range_items WHERE id>=0"
    split = ("SELECT count(*) FILTER (WHERE id<430 AND qty IS NOT NULL) AS a,"
             "count(*) FILTER (WHERE id>444) AS b FROM range_items WHERE id BETWEEN 424 AND 450")
    mixed = ("SELECT count(qty) AS n,sum(qty) AS total,min(qty) AS lo,max(qty) AS hi,"
             "count(*) FILTER (WHERE id=427) AS missing FROM range_items "
             "WHERE id BETWEEN 424 AND 430 OR id BETWEEN 444 AND 450")

    def count(sql, n, ready=b"I"):
        wire.query(sql, rows=[(str(n),)], fields=[("n", 20)], ready=ready)

    def plan(sql):
        frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
        return " ".join(row[0].decode() for row in wire.client.data_row_values(frames))

    count(narrow, 27)
    count(point, 1)
    count(wide, 2048)
    count(narrow + " AND id<100", 0)
    count(narrow + " AND qty IS NULL", 4)
    count(point + " OR qty=430", 2)
    count(narrow + " OR id BETWEEN 430 AND 439", 27)
    count("SELECT count(*) AS n FROM range_items WHERE id=-1", 0)
    wire.query(split, rows=[("5", "6")], fields=[("a", 20), ("b", 20)])
    wire.query(mixed, rows=[("12", "5243", "424", "450", "1")],
               fields=[("n", 20), ("total", 20), ("lo", 23), ("hi", 23), ("missing", 20)])
    wire.query("SELECT count(*) FILTER (WHERE id=425) AS a,count(*) AS b FROM range_items",
               rows=[("1", "2048")], fields=[("a", 20), ("b", 20)])
    if check_plan:
        for sql, reads in ((narrow, 27), (point, 1), (split, 12), (mixed, 14)):
            details = plan(sql)
            assert "usedPrimaryKeyRange=true" in details and f"heapRowsFetched={reads}," in details, details
        details = plan(wide)
        assert "IntegerPrimaryKeyRange" not in details and "rows=2048" in details, details

    limited = "SELECT count(*) AS n FROM range_items WHERE id BETWEEN 10 AND 809"
    wire.command("SET work_mem='64kB'", "SET")
    count(limited, 800)
    if check_plan:
        details = plan(limited)
        assert "usedPrimaryKeyRange=false" in details and "rows=2048" in details, details
    wire.command("RESET work_mem", "RESET")
    if check_plan:
        details = plan(limited)
        assert "usedPrimaryKeyRange=true" in details and "heapRowsFetched=800," in details, details

    wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
    count(narrow, 27, b"T")
    if check_plan:
        details = plan(narrow)
        assert "usedPrimaryKeyRange=true" not in details and "rows=2048" in details, details
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("DELETE FROM range_items WHERE id=425", "DELETE 1", b"T")
    count(point, 0, b"T")
    count(narrow, 26, b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    count(point, 1, b"T")
    peer.command("DELETE FROM range_items WHERE id=425", "DELETE 1")
    count(point, 1, b"T")
    count(narrow, 27, b"T")
    wire.command("COMMIT", "COMMIT")
    count(point, 0)
    count(narrow, 26)

    wire.command("CREATE ROLE range_reader", "CREATE ROLE")
    wire.command("GRANT SELECT ON range_items TO range_reader", "GRANT")
    wire.command("ALTER TABLE range_items ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command("CREATE POLICY read_one ON range_items FOR SELECT USING (id=430)", "CREATE POLICY")
    wire.command("SET ROLE range_reader", "SET")
    count(narrow, 1)
    count("SELECT count(*) AS n FROM range_items WHERE id=429", 0)
    wire.query("SELECT sum(id) AS total FROM range_items WHERE id BETWEEN 424 AND 450",
               rows=[("430",)], fields=[("total", 20)])
    wire.command("RESET ROLE", "RESET")
    wire.command("ALTER TABLE range_items DISABLE ROW LEVEL SECURITY", "ALTER TABLE")
    count(narrow, 26)


def check_heap_batches(wire, peer, server):
    wire.command("CREATE TABLE batch_items(id integer, qty integer, label text)", "CREATE TABLE")
    values = {i: (None if i % 7 == 0 else i - 200) for i in range(420)}
    for start in range(0, len(values), 60):
        rows = ",".join(f"({i},{values[i] if values[i] is not None else 'NULL'},'{('v' * 80)}')"
                        for i in range(start, start + 60))
        wire.command("INSERT INTO batch_items VALUES " + rows, "INSERT 0 60")
    count = "SELECT count(*) AS n FROM batch_items"
    aggregate = ("SELECT count(*) AS n,count(qty) AS present,sum(qty) AS total,"
                 "min(qty) AS low,max(qty) AS high,count(*) FILTER (WHERE qty IS NULL) AS missing "
                 "FROM batch_items WHERE id BETWEEN 25 AND 390")

    def verify(model, ready=b"I"):
        wire.query(count, rows=[(str(len(model)),)], fields=[("n", 20)], ready=ready)
        selected = [v for i, v in model.items() if 25 <= i <= 390]
        integers = [v for v in selected if v is not None]
        expected = (len(selected), len(integers), sum(integers), min(integers), max(integers),
                    len(selected) - len(integers))
        wire.query(aggregate, rows=[tuple(map(str, expected))], ready=ready,
                   fields=[("n", 20), ("present", 20), ("total", 20), ("low", 23),
                           ("high", 23), ("missing", 20)])

    verify(values)
    if server:
        for sql, mode in ((count, "visibleCount"), (aggregate, "fixedFields")):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in wire.client.data_row_values(frames)]
            assert any("batchMode=" + mode in line for line in plan), plan
            batches = re.search(r"heapBatches=([0-9]+)", " ".join(plan))
            assert batches and 1 < int(batches[1]) < len(values), plan
            assert any("TableScan" in line and "rows=420" in line for line in plan), plan

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    verify(values, b"T")
    peer.command("DELETE FROM batch_items WHERE id BETWEEN 80 AND 219", "DELETE 140")
    verify(values, b"T")
    wire.command("COMMIT", "COMMIT")
    current = {i: v for i, v in values.items() if not 80 <= i <= 219}
    verify(current)
    if server:
        wire.command("CHECKPOINT", "CHECKPOINT")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE batch_items SET qty=-55 WHERE id=350", "UPDATE 1", b"T")
    wire.command("DELETE FROM batch_items WHERE id=349", "DELETE 1", b"T")
    changed = current.copy()
    changed[350] = -55
    del changed[349]
    verify(changed, b"T")
    if server:
        runner.restart_ours_after_crash(server, wire.client)
        wire.sock = server["sock"]
    else:
        wire.command("ROLLBACK", "ROLLBACK")
    verify(current)


def main():
    reference = "--reference18" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            peer_sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, database, password=password)
            client.startup_reference(peer_sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer_sock = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer_sock, "alice", "info")
        wire = Wire(client, sock, "--extended" in sys.argv)
        check_counts(wire, check_plan=not reference)
        peer = Wire(client, peer_sock, wire.extended)
        check_integer_reductions(wire, peer, check_plan=not reference)
        check_text_reductions(wire, peer, check_plan=not reference)
        check_integer_expressions(wire, peer, check_plan=not reference)
        check_grouped_projection(wire, peer, check_plan=not reference)
        check_primary_ranges(wire, peer, check_plan=not reference)
        check_heap_batches(wire, peer, None if reference else server)
        # check_heap_batches restarts our server with uncommitted writes.
        wire.query("SELECT count(*) AS n FROM range_items WHERE id BETWEEN 424 AND 450",
                   rows=[("26",)], fields=[("n", 20)])
        print("Stored counts, primary ranges, grouped inputs, integer and text-length reductions passed")


if __name__ == "__main__":
    main()
