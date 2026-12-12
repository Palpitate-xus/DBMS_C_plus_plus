#!/usr/bin/env python3
"""Verify grouping and aggregate input selection with integer indexes."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import socket
import struct
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


GROUPED_RANGE = ("SELECT id,sum(qty) AS n FROM grouped_range WHERE id<=150 "
                 "GROUP BY id,padding,details HAVING (id BETWEEN 121 AND 125 OR id BETWEEN 149 AND 154) "
                 "AND sum(qty)>4")
HEAP_GROUP_TEXT = ("SELECT id,sum(octet_length(details)) AS n FROM grouped_heap GROUP BY id "
                   "HAVING id BETWEEN -8 AND -7 ORDER BY id")
SECONDARY_GROUP = ("SELECT batch,sum(qty) AS n FROM grouped_indexed GROUP BY batch "
                   "HAVING batch IN (-11,-9,-11,NULL,9223372036854775807) AND sum(qty)>30 ORDER BY batch")

SECONDARY_TOTAL = ("SELECT count(*) AS n,sum(qty) AS total,count(details) AS notes FROM grouped_indexed "
                   "WHERE batch IN (-11,-9,-11,NULL)")
TOTAL_FIELDS = [("n", 20), ("total", 20), ("notes", 20)]


def explain(wire, sql):
    frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
    rows, state, message, _, tag = runner.decode_wire_result(frames)
    assert state is None and tag == "EXPLAIN", (sql, state, message, tag)
    return "\n".join(line[0] for line in rows)


def check_grouping(wire, *, reference):
    wire.command("CREATE TABLE grouped_item(id integer PRIMARY KEY, label text, details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_item VALUES (1,'one',repeat('🧪',5000)), (2,NULL,NULL),"
                 "(3,'three',repeat('汉',6800))", "INSERT 0 3")
    fields = [("id", 23), ("label", 25), ("n", 20)]
    rows = [("1", "one", "1"), ("2", None, "1"), ("3", "three", "1")]
    sql = "SELECT id,label,count(*) AS n FROM grouped_item GROUP BY id,label,details ORDER BY id"
    wire.query(sql, rows=rows, fields=fields, tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY id "
               "HAVING label IS NOT NULL ORDER BY label", rows=[rows[0], rows[2]], fields=fields, tag="SELECT 2")
    wire.query("SELECT i.id,(SELECT i.label || '!') AS label,count(*) AS n FROM grouped_item i "
               "GROUP BY i.id ORDER BY i.id", rows=[("1", "one!", "1"), ("2", None, "1"), ("3", "three!", "1")],
               fields=fields, tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n,grouping(label) AS flag FROM grouped_item "
               "GROUP BY id,label ORDER BY id", rows=[(*row, "0") for row in rows], tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY GROUPING SETS ((id,label),(id)) "
               "ORDER BY id,label", rows=[value for row in rows for value in (row, (row[0], None, row[2]))],
               fields=fields, tag="SELECT 6")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY ROLLUP(id)", state="42803", tag=None)
    wire.query("SELECT id,label,count(*) AS n FROM (SELECT * FROM grouped_item) derived GROUP BY id",
               state="42803", tag=None)
    if not reference:
        plan = explain(wire, sql)
        assert "redundantGroupKeys=2" in plan and "groupInput=selected columns," in plan, plan

    wire.command("CREATE ROLE grouped_reader", "CREATE ROLE")
    wire.command("GRANT SELECT (id,label) ON grouped_item TO grouped_reader", "GRANT")
    wire.command("SET ROLE grouped_reader", "SET")
    wire.query(sql, state="42501", tag=None)
    wire.query("SELECT id,label,count(*) FROM grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id ORDER BY id",
               rows=rows, tag="SELECT 3")
    wire.command("RESET ROLE", "RESET")

    wire.command("CREATE TABLE grouped_order(id integer,qty integer)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_order VALUES (1,2),(1,5),(4,8),(NULL,7)", "INSERT 0 4")
    wire.query("SELECT i.id,i.label,count(*) AS n FROM grouped_order o LEFT JOIN grouped_item i ON i.id=o.id "
               "GROUP BY i.id,i.label ORDER BY i.id", rows=[("1", "one", "2"), (None, None, "2")],
               fields=fields, tag="SELECT 2")

    wire.command("CREATE TABLE grouped_pair(a integer,b integer,label text,PRIMARY KEY(a,b))", "CREATE TABLE")
    wire.command("INSERT INTO grouped_pair VALUES (1,1,'a'),(1,2,'b')", "INSERT 0 2")
    wire.query("SELECT a,b,label,count(*) FROM grouped_pair GROUP BY a,b,label ORDER BY b",
               rows=[("1", "1", "a", "1"), ("1", "2", "b", "1")], tag="SELECT 2")
    wire.query("SELECT a,label,count(*) FROM grouped_pair GROUP BY a", state="42803", tag=None)

    wire.command("CREATE TABLE grouped_child() INHERITS (grouped_item)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_child VALUES (1,'child','new')", "INSERT 0 1")
    query = "SELECT id,label,count(*) FROM grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id,label ORDER BY id,label"
    wire.query(query, rows=[("1", "child", "1"), *rows], tag="SELECT 4")
    if not reference:
        assert "redundantGroupKeys" not in explain(wire, query)
    wire.query("SELECT id,label,count(*) FROM ONLY grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id,label ORDER BY id",
               rows=rows, tag="SELECT 3")

    wire.command("CREATE TABLE grouped_temp(id integer, label text)", "CREATE TABLE")
    wire.command("CREATE TEMP TABLE grouped_temp(id integer PRIMARY KEY, label text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_temp VALUES (1,'temporary'),(2,NULL)", "INSERT 0 2")
    result = [("1", "temporary", "1"), ("2", None, "1")]
    wire.query("SELECT id,label,count(*) FROM pg_temp.grouped_temp TABLESAMPLE SYSTEM(100) GROUP BY id ORDER BY id",
               rows=result, tag="SELECT 2")
    wire.query("SELECT t.n,t.v,count(*) FROM grouped_temp AS t(n,v) GROUP BY t.n ORDER BY t.n",
               rows=result, tag="SELECT 2")
    wire.query("SELECT id,label,count(*) FROM public.grouped_temp GROUP BY id", state="42803", tag=None)

    wire.command("CREATE TABLE grouped_spill(id integer PRIMARY KEY,label text,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_spill SELECT i,repeat(md5(i::text),8),repeat('x',10000) "
                 "FROM generate_series(1,256) g(i)", "INSERT 0 256")
    wire.command("SET work_mem='64kB'", "SET")
    spill = "SELECT id,left(label,8) AS tag,count(*) FROM grouped_spill GROUP BY id,label,details " \
            "HAVING id>0 AND count(*)>0 ORDER BY id DESC LIMIT 2"
    wire.query(spill, rows=[("256", "f718499c", "1"), ("255", "fe131d7f", "1")], tag="SELECT 2")
    if not reference:
        plan = explain(wire, spill)
        assert "redundantGroupKeys=2" in plan and re.search(r"groupSpillBytes=[1-9]\d*", plan), plan
    wire.command("RESET work_mem", "RESET")


def check_group_page(wire, peer, *, reference):
    wire.command("CREATE TABLE grouped_page(id integer PRIMARY KEY, label text, qty integer, details text)",
                 "CREATE TABLE")
    wire.command("INSERT INTO grouped_page "
                 "SELECT i,CASE WHEN i%3<>0 THEN 'item-'||i END,"
                 "CASE WHEN i%2=0 THEN i END,repeat(md5(i::text),625) "
                 "FROM generate_series(1,96) g(i) ORDER BY i*61%97", "INSERT 0 96")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")

    def labels(keys):
        return [(str(i), f"item-{i}" if i % 3 else None, "1") for i in keys]

    fields = [("id", 23), ("label", 25), ("n", 20)]
    page = "SELECT id,label,count(*) AS n FROM grouped_page WHERE id>=50 AND id<70 " \
           "GROUP BY id,label,details ORDER BY id OFFSET 3 LIMIT 5"
    wire.query(page, rows=labels(range(53, 58)), fields=fields, tag="SELECT 5")
    having_page = "SELECT id,label,count(*) AS n FROM grouped_page WHERE id<70 " \
                  "GROUP BY id,label,details HAVING 50<=id ORDER BY id OFFSET 3 LIMIT 5"
    wire.query(having_page, rows=labels(range(53, 58)), fields=fields, tag="SELECT 5")
    list_page = "SELECT id,label,count(*) AS n FROM grouped_page WHERE id IN (53,55,55,57,NULL) " \
                "GROUP BY id,label HAVING id>=52 ORDER BY id DESC LIMIT 2"
    wire.query(list_page, rows=labels((57, 55)), fields=fields, tag="SELECT 2")
    count_only = "SELECT id,count(*) AS n FROM grouped_page GROUP BY id ORDER BY 1 DESC LIMIT 4"
    wire.query(count_only, rows=[(str(i), "1") for i in range(96, 92, -1)],
               fields=[("id", 23), ("n", 20)], tag="SELECT 4")
    filtered = "SELECT id AS item,label,sum(qty+1) AS n,count(*) FILTER (WHERE qty>40) AS flagged " \
               "FROM grouped_page WHERE id>=33 AND label IS NOT NULL GROUP BY id,label,details " \
               "ORDER BY item DESC OFFSET 2 LIMIT 4"
    selected = [i for i in range(96, 32, -1) if i % 3][2:6]
    wire.query(filtered, rows=[(str(i), f"item-{i}", str(i+1) if i % 2 == 0 else None,
                                 str(int(i % 2 == 0))) for i in selected], tag="SELECT 4")
    cases = [
        ("WHERE id>96 GROUP BY id,label ORDER BY id LIMIT 5", [], "SELECT 0"),
        ("WHERE id>=94 GROUP BY id,label ORDER BY id LIMIT 8", labels(range(94, 97)), "SELECT 3"),
        ("GROUP BY id,label HAVING id>=90 ORDER BY id LIMIT 3", labels(range(90, 93)), "SELECT 3"),
        ("WHERE (id>=50 AND id<=53) OR id>=95 GROUP BY id,label ORDER BY id DESC LIMIT 4",
         labels((96, 95, 53, 52)), "SELECT 4"),
        ("GROUP BY id,label HAVING id BETWEEN 50 AND 53 OR id>=95 ORDER BY id DESC LIMIT 4",
         labels((96, 95, 53, 52)), "SELECT 4"),
        ("WHERE id>=60 GROUP BY id,label HAVING id<50 ORDER BY id LIMIT 4", [], "SELECT 0"),
        ("GROUP BY id,label HAVING id IS NULL ORDER BY id LIMIT 4", [], "SELECT 0"),
        ("GROUP BY id,label HAVING id>2147483647 ORDER BY id LIMIT 4", [], "SELECT 0"),
        ("WHERE qty>=54 GROUP BY id,label HAVING id>=53 ORDER BY id LIMIT 3",
         labels((54, 56, 58)), "SELECT 3"),
        ("GROUP BY id,label HAVING id>=90 AND count(*)=1 ORDER BY id LIMIT 3",
         labels(range(90, 93)), "SELECT 3"),
    ]
    for tail, expected, tag in cases:
        wire.query("SELECT id,label,count(*) AS n FROM grouped_page " + tail, rows=expected, fields=fields, tag=tag)

    if wire.extended:
        for clause, body in (
            ("where", "WHERE id>=$1 GROUP BY id,label,details"),
            ("having", "GROUP BY id,label,details HAVING id>=$1"),
        ):
            name = ("grouped_page_" + clause).encode()
            parameterized = f"SELECT id,label,count(*) AS n FROM grouped_page {body} ORDER BY id LIMIT 3"
            wire.check(parameterized, wire.exchange(wire.parse(parameterized, name, (23,)) + wire.packet(b"S")),
                       tag=None)
            for bound, wanted in ((60, range(60, 63)), (95, range(95, 97)), (None, ())):
                argument = None if bound is None else struct.pack("!i", bound)
                packets = wire.bind(name, (argument,), input_formats=(1,)) + wire.describe_portal() + wire.execute()
                wire.check(parameterized, wire.exchange(packets + wire.packet(b"S")), rows=labels(wanted),
                           fields=fields, tag=f"SELECT {len(wanted)}")

    if not reference:
        for sql, fetched in ((page, 8), (having_page, 8), (list_page, 2), (count_only, 4)):
            plan = explain(wire, sql)
            assert "usedPrimaryKeyPage=true" in plan and f"heapRowsFetched={fetched}," in plan, plan
        plan = explain(wire, filtered)
        assert "usedPrimaryKeyPage=true" in plan and "indexNullFilter=true" in plan, plan
        plan = explain(wire, "SELECT id,label,count(*) FROM grouped_page "
                       "GROUP BY id,label HAVING id>=90 AND count(*)=1 ORDER BY id LIMIT 3")
        assert "usedPrimaryKeyPage=true" not in plan and "IntegerPrimaryKeyRange" in plan, plan
        wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
        wire.query(having_page, rows=labels(range(53, 58)), fields=fields, tag="SELECT 5", ready=b"T")
        plan = explain(wire, having_page)
        assert "usedPrimaryKeyPage=false" in plan and "groupInputRowsRejected=49" in plan, plan
        wire.command("ROLLBACK", "ROLLBACK")

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(having_page, rows=labels(range(53, 58)), fields=fields, tag="SELECT 5", ready=b"T")
    peer.command("UPDATE grouped_page SET label='newest' WHERE id=53", "UPDATE 1")
    wire.query(having_page, rows=labels(range(53, 58)), fields=fields, tag="SELECT 5", ready=b"T")
    if not reference:
        plan = explain(wire, having_page)
        assert "usedPrimaryKeyPage=false" in plan, plan
    wire.command("COMMIT", "COMMIT")
    wire.query(having_page, rows=[("53", "newest", "1"), *labels(range(54, 58))], fields=fields, tag="SELECT 5")


def check_group_range(wire, peer, *, reference):
    wire.command("CREATE TABLE grouped_range(id integer PRIMARY KEY,qty integer,padding text,details text)",
                 "CREATE TABLE")
    wire.command("INSERT INTO grouped_range SELECT i,i%10,repeat(md5(i::text),32),"
                 "repeat(md5((i+1)::text),625) FROM generate_series(1,192) g(i)", "INSERT 0 192")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")

    fields = [("id", 23), ("n", 20)]
    ranked = GROUPED_RANGE + " ORDER BY n DESC,id DESC"
    rows = [("149", "9"), ("125", "5")]
    wire.query(ranked, rows=rows, fields=fields, tag="SELECT 2")
    wire.query(GROUPED_RANGE + " ORDER BY id LIMIT 1", rows=rows[1:], fields=fields, tag="SELECT 1")
    wire.query(GROUPED_RANGE + " ORDER BY n DESC OFFSET 1 FETCH FIRST 1 ROW WITH TIES",
               rows=rows[1:], fields=fields, tag="SELECT 1")
    ties = "SELECT sum(qty) AS n FROM grouped_range GROUP BY id " \
           "HAVING id BETWEEN 131 AND 149 AND sum(qty)>4 ORDER BY n DESC FETCH FIRST 1 ROW WITH TIES"
    wire.query(ties, rows=[("9",), ("9",)], fields=[("n", 20)], tag="SELECT 2")
    wire.query(ties.replace("FIRST 1", "FIRST 0"), rows=[], fields=[("n", 20)], tag="SELECT 0")
    wire.query(GROUPED_RANGE + " AND sum(qty)=5", rows=rows[1:], fields=fields, tag="SELECT 1")
    wire.query("SELECT id,sum(qty) AS n FROM grouped_range WHERE id>=188 GROUP BY id ORDER BY id",
               rows=[(str(i), str(i % 10)) for i in range(188, 193)], fields=fields, tag="SELECT 5")
    wide = "SELECT id,sum(qty) AS n FROM grouped_range GROUP BY id HAVING id>0 AND sum(qty)>8 ORDER BY id LIMIT 1"
    wire.query(wide, rows=[("9", "9")], fields=fields, tag="SELECT 1")
    if not reference:
        for sql in (ranked, GROUPED_RANGE + " ORDER BY id LIMIT 1"):
            plan = explain(wire, sql)
            assert "usedPrimaryKeyRange=true" in plan and "heapRowsFetched=7," in plan, plan
            assert "indexRanges=2," in plan and "usedPrimaryKeyPage=true" not in plan, plan
        assert "usedPrimaryKeyRange=false" in explain(wire, wide)
        wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
        wire.query(ranked, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
        assert "usedPrimaryKeyRange=false" in explain(wire, ranked)
        wire.command("ROLLBACK", "ROLLBACK")
        needed_text = "SELECT id,octet_length(details) AS n FROM grouped_range GROUP BY id,details " \
                      "HAVING id BETWEEN 121 AND 127 ORDER BY id"
        assert "usedPrimaryKeyRange=true" in explain(wire, needed_text)
        wire.command("SET work_mem='64kB'", "SET")
        wire.query(needed_text, rows=[(str(i), "20000") for i in range(121, 128)],
                   fields=[("id", 23), ("n", 23)], tag="SELECT 7")
        assert "usedPrimaryKeyRange=false" in explain(wire, needed_text)
        wire.command("RESET work_mem", "RESET")

    if wire.extended:
        sql = "SELECT id,sum(qty) AS n FROM grouped_range GROUP BY id " \
              "HAVING id BETWEEN $1 AND 150 AND sum(qty)>4 ORDER BY id"
        statement = b"grouped_range_bound"
        wire.check(sql, wire.exchange(wire.parse(sql, statement, (23,)) + wire.packet(b"S")), tag=None)
        for start, expected in ((145, [(str(i), str(i % 10)) for i in range(145, 150)]),
                                (148, [("148", "8"), ("149", "9")]), (None, [])):
            argument = None if start is None else struct.pack("!i", start)
            packets = wire.bind(statement, (argument,), input_formats=(1,)) + wire.describe_portal() + wire.execute()
            wire.check(sql, wire.exchange(packets + wire.packet(b"S")), rows=expected,
                       fields=fields, tag=f"SELECT {len(expected)}")

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(ranked, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
    peer.command("UPDATE grouped_range SET qty=0 WHERE id=149", "UPDATE 1")
    wire.query(ranked, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
    if not reference:
        assert "usedPrimaryKeyRange=false" in explain(wire, ranked)
    wire.command("COMMIT", "COMMIT")
    wire.query(ranked, rows=rows[1:], fields=fields, tag="SELECT 1")


def check_group_arithmetic(wire, *, reference):
    # The mixed-timestamp routing probe must leave actual arithmetic type
    # resolution to the binder, including below a comparison.
    pk = "SELECT id,label,count(*) AS n FROM ONLY grouped_item"
    wire.query(pk + " GROUP BY id HAVING (id%3)+1=1 ORDER BY id",
               rows=[("3", "three", "1")], fields=[("id", 23), ("label", 25), ("n", 20)])
    wire.query(pk + " GROUP BY id,label,details HAVING id+1>2 ORDER BY id",
               rows=[("2", None, "1"), ("3", "three", "1")], tag="SELECT 2")
    nonunique = "SELECT id,count(*) AS n FROM grouped_order GROUP BY id " +                "HAVING (id+1)%2=0 AND sum(qty)+1>6 ORDER BY id"
    wire.query(nonunique, rows=[("1", "2")], fields=[("id", 23), ("n", 20)])
    if not reference:
        plan = explain(wire, nonunique)
        assert "TypedGroupAggregate" in plan and "Actual rows: 1" in plan, plan
    wire.query("SELECT label,count(*) FROM ONLY grouped_item WHERE id<0 "
               "GROUP BY label HAVING label%3=0", state="42883", tag=None)
    wire.query(pk + " GROUP BY id HAVING id/(id-1)>0", state="22012", tag=None)
    wire.query(pk + " GROUP BY id HAVING id+2147483647>0", state="22003", tag=None)

    # Explicit grouping sets keep NULL when the key is absent.
    wire.query("SELECT id,count(*) AS n FROM grouped_order GROUP BY ROLLUP(id) "
               "HAVING (id+1)%2=0 OR grouping(id)=1 ORDER BY id",
               rows=[("1", "2"), (None, "4")], fields=[("id", 23), ("n", 20)], tag="SELECT 2")
    early = "SELECT id,sum(12/(id-4)) AS n FROM grouped_order GROUP BY id " \
            "HAVING id BETWEEN 1 AND 2 AND sum(12/(id-4))<-6"
    wire.query(early, rows=[("1", "-8")], fields=[("id", 23), ("n", 20)])
    if not reference:
        assert "heapGroupRowsRejected=2" in explain(wire, early)
    wire.query("SELECT id,count(*) AS n FROM grouped_order GROUP BY id "
               "HAVING id=1 OR id IS NULL ORDER BY id",
               rows=[("1", "2"), (None, "1")], fields=[("id", 23), ("n", 20)], tag="SELECT 2")
    wire.query("SELECT sum(qty) AS n FROM grouped_order GROUP BY id HAVING sum(qty)>6 "
               "ORDER BY n DESC OFFSET 1 FETCH FIRST 1 ROW WITH TIES",
               rows=[("7",), ("7",)], fields=[("n", 20)], tag="SELECT 2")
    common_key = "SELECT id,qty,count(*) AS n FROM grouped_order GROUP BY GROUPING SETS ((id,qty),(id)) " \
                 "HAVING id>=1 ORDER BY id,qty"
    wire.query(common_key,
               rows=[("1", "2", "1"), ("1", "5", "1"), ("1", None, "2"),
                     ("4", "8", "1"), ("4", None, "1")], tag="SELECT 5")
    if not reference:
        assert "heapGroupRowsRejected=1" in explain(wire, common_key)
    subtotal = "SELECT id,qty,count(*) AS n FROM grouped_order GROUP BY GROUPING SETS ((id),(qty)) " \
               "HAVING id IS NULL ORDER BY qty"
    wire.query(subtotal, rows=[(None, "2", "1"), (None, "5", "1"), (None, "7", "1"),
                               (None, "8", "1"), (None, None, "1")], tag="SELECT 5")
    if not reference:
        plan = explain(wire, subtotal)
        assert "groupInputRowsRejected" not in plan and "heapGroupRowsRejected" not in plan, plan
    if wire.extended:
        sql = pk + " GROUP BY id HAVING id%$1=0 ORDER BY id"
        name = b"grouped_arithmetic"
        wire.check(sql, wire.exchange(wire.parse(sql, name, (23,)) + wire.packet(b"S")), tag=None)
        for divisor, wanted, code in (
            (2, [("2", None, "1")], None),
            (3, [("3", "three", "1")], None),
            (0, [], "22012"),
            (None, [], None),
        ):
            argument = None if divisor is None else struct.pack("!i", divisor)
            packets = wire.bind(name, (argument,), input_formats=(1,)) + wire.describe_portal() + wire.execute()
            wire.check(sql, wire.exchange(packets + wire.packet(b"S")), rows=wanted,
                       fields=[("id", 23), ("label", 25), ("n", 20)] if not code else None,
                       tag=None if code else f"SELECT {len(wanted)}", state=code)


def check_heap_group_filter(wire, peer, *, reference):
    wire.command("CREATE TABLE grouped_heap(id smallint,bucket bigint,qty integer,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_heap VALUES (-8,-9223372036854775808,3,NULL),(-8,1,4,NULL),"
                 "(-7,1,8,NULL),(4,9223372036854775807,7,repeat(md5('a'),625)),"
                 "(4,2,10,repeat(md5('b'),625)),(NULL,2,9,NULL),(NULL,3,-1,NULL),"
                 "(-9,NULL,1,repeat(md5('c'),625))", "INSERT 0 8")
    fields = [("id", 21), ("n", 20)]
    base = "SELECT id,sum(qty) AS n FROM grouped_heap WHERE qty>=0 GROUP BY id "
    sql = base + "HAVING (id BETWEEN -8 AND -7 OR id IS NULL) AND sum(qty)>6 ORDER BY id"
    rows = [("-8", "7"), ("-7", "8"), (None, "9")]
    wire.query(sql, rows=rows, fields=fields, tag="SELECT 3")
    opaque_where = sql.replace("qty>=0", "qty+1>0")
    wire.query(opaque_where, rows=rows, fields=fields, tag="SELECT 3")
    wire.query("SELECT bucket,sum(qty) AS n FROM grouped_heap GROUP BY bucket "
               "HAVING bucket< -9223372036854775807 OR bucket>=9223372036854775806 ORDER BY bucket",
               rows=[("-9223372036854775808", "3"), ("9223372036854775807", "7")],
               fields=[("bucket", 20), ("n", 20)], tag="SELECT 2")
    shared_key = "SELECT id,bucket,sum(qty) AS n FROM grouped_heap GROUP BY GROUPING SETS ((id,bucket),(id)) " \
                 "HAVING id BETWEEN -8 AND -7 AND sum(qty)>=4 ORDER BY id,bucket NULLS LAST"
    wire.query(shared_key, rows=[("-8", "1", "4"), ("-8", None, "7"), ("-7", "1", "8"), ("-7", None, "8")],
               fields=[("id", 21), ("bucket", 20), ("n", 20)], tag="SELECT 4")
    only_null = "SELECT id,sum(qty) AS n FROM grouped_heap GROUP BY id HAVING id IS NULL"
    wire.query(only_null, rows=[(None, "8")], fields=fields, tag="SELECT 1")
    wire.query(only_null.replace("FROM grouped_heap", "FROM grouped_heap TABLESAMPLE SYSTEM(100)"),
               rows=[(None, "8")], fields=fields, tag="SELECT 1")
    wire.query(HEAP_GROUP_TEXT, rows=[("-8", None), ("-7", None)], fields=fields, tag="SELECT 2")
    if not reference:
        def heap_rows_read():
            frames = wire.client.simple_query(wire.sock, "SELECT * FROM pg_catalog.pg_stat_tables")
            values, state, message, names, _ = runner.decode_wire_result(frames)
            assert state is None, message
            row, = (row for row in values if row[names.index("relname")] == "grouped_heap")
            return int(row[names.index("seq_tup_read")])

        before = heap_rows_read()
        wire.query(HEAP_GROUP_TEXT, rows=[("-8", None), ("-7", None)], fields=fields, tag="SELECT 2")
        assert heap_rows_read() - before == 8
        for query, rejected in ((sql, 3), (shared_key, 5), (only_null, 6), (HEAP_GROUP_TEXT, 5)):
            plan = explain(wire, query)
            assert re.search(rf"heapGroupRowsRejected={rejected}\b", plan), plan
        plan = explain(wire, opaque_where)
        assert "heapGroupRowsRejected" not in plan and "groupInputRowsRejected=3" in plan, plan

    if wire.extended:
        parameterized = "SELECT id,sum(qty) AS n FROM grouped_heap GROUP BY id HAVING id=$1 ORDER BY id"
        name = b"heap_group_key"
        wire.check(parameterized, wire.exchange(wire.parse(parameterized, name, (21,)) + wire.packet(b"S")), tag=None)
        for bound, expected in ((-8, [("-8", "7")]), (4, [("4", "17")]), (None, [])):
            value = None if bound is None else struct.pack("!h", bound)
            packets = wire.bind(name, (value,), input_formats=(1,)) + wire.describe_portal() + wire.execute()
            wire.check(parameterized, wire.exchange(packets + wire.packet(b"S")), rows=expected,
                       fields=fields, tag=f"SELECT {len(expected)}")

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(sql, rows=rows, fields=fields, tag="SELECT 3", ready=b"T")
    peer.command("UPDATE grouped_heap SET id=4 WHERE id=-7", "UPDATE 1")
    wire.query(sql, rows=rows, fields=fields, tag="SELECT 3", ready=b"T")
    wire.command("COMMIT", "COMMIT")
    wire.query(sql, rows=[rows[0], rows[2]], fields=fields, tag="SELECT 2")


def check_secondary_totals(wire, *, reference):
    wire.query(SECONDARY_TOTAL, rows=[("16", "72", "16")], fields=TOTAL_FIELDS, tag="SELECT 1")
    missing = SECONDARY_TOTAL.replace("-11,-9,-11,NULL", "801,802")
    wire.query(missing, rows=[("0", None, "0")], fields=TOTAL_FIELDS, tag="SELECT 1")
    residual = SECONDARY_TOTAL + " AND qty>=3"
    wire.query(residual, rows=[("12", "66", "12")], fields=TOTAL_FIELDS, tag="SELECT 1")
    filtered = ("SELECT sum(qty) FILTER (WHERE batch BETWEEN -11 AND -9) AS total,"
                "count(*) FILTER (WHERE batch IN (-9,-7)) AS n FROM grouped_indexed")
    pair = [("total", 20), ("n", 20)]
    wire.query(filtered, rows=[("108", "16")], fields=pair, tag="SELECT 1")
    clipped = filtered + " WHERE batch>=-9 AND qty>2"
    wire.query(clipped, rows=[("33", "12")], fields=pair, tag="SELECT 1")
    all_rows = filtered.replace(" FILTER (WHERE batch IN (-9,-7))", "")
    wire.query(all_rows, rows=[("108", "260")], fields=pair, tag="SELECT 1")
    nullable = filtered.replace("batch IN (-9,-7)", "batch=-9 OR batch IS NULL")
    wire.query(nullable, rows=[("108", "10")], fields=pair, tag="SELECT 1")
    other_key = ("SELECT qty,count(*) AS n FROM grouped_indexed WHERE batch IN (-11,-9,-11) "
                 "GROUP BY qty ORDER BY qty")
    by_qty = [(str(qty), "2") for qty in range(1, 9)]
    qty_fields = [("qty", 23), ("n", 20)]
    wire.query(other_key, rows=by_qty, fields=qty_fields, tag="SELECT 8")
    subtotal = other_key.replace("GROUP BY qty", "GROUP BY GROUPING SETS ((qty),())")
    wire.query(subtotal, rows=[*by_qty, (None, "16")], fields=qty_fields, tag="SELECT 9")
    arithmetic = ("SELECT sum(10/(qty-1)) FILTER (WHERE qty>1) AS total,"
                  "count(*) AS n FROM grouped_indexed WHERE batch=-11")
    wire.query(arithmetic, rows=[("24", "8")], fields=pair, tag="SELECT 1")
    wire.query(arithmetic.replace("qty>1", "qty>=1"), state="22012", tag=None)
    text = "SELECT sum(octet_length(details)) AS n FROM grouped_indexed WHERE batch=-11"
    wire.query(text, rows=[("160000",)], fields=[("n", 20)], tag="SELECT 1")
    wide = SECONDARY_TOTAL.replace("batch IN (-11,-9,-11,NULL)", "batch BETWEEN -12 AND 19")
    wire.query(wide, rows=[("256", "1152", "256")], fields=TOTAL_FIELDS, tag="SELECT 1")
    if not reference:
        for sql, fetched, keys in ((SECONDARY_TOTAL, 16, 2), (missing, 0, 2), (residual, 16, 2),
                                   (filtered, 32, 4), (clipped, 16, 2), (arithmetic, 8, 1),
                                   (other_key, 16, 2), (text, 8, 1)):
            plan = explain(wire, sql)
            assert "usedSecondaryKeys=true" in plan and f"heapRowsFetched={fetched}," in plan, plan
            assert f"lookupKeys={keys}," in plan, plan
        for sql in (all_rows, nullable):
            assert "IntegerSecondaryIndexKeys" not in explain(wire, sql)
        assert "usedSecondaryKeys=false" in explain(wire, wide)
        wire.command("SET work_mem='64kB'", "SET")
        wire.query(text, rows=[("160000",)], fields=[("n", 20)], tag="SELECT 1")
        assert "usedSecondaryKeys=false" in explain(wire, text)
        wire.command("RESET work_mem", "RESET")
    if wire.extended:
        frames = wire.exchange(wire.parse(SECONDARY_TOTAL) + wire.bind(result_format=1) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(frames) == [[struct.pack("!q", n) for n in (16, 72, 16)]], frames
        assert [(f[0].decode(), f[3], f[6]) for f in wire.client.row_description_fields(frames)] == [
            (name, oid, 1) for name, oid in TOTAL_FIELDS]
        assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], frames


def check_group_secondary_index(wire, peer, *, reference):
    wire.command("CREATE TABLE grouped_indexed(batch bigint,qty integer,padding text,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_indexed SELECT (i-1)/8-12,1+(i-1)%8,repeat(md5(i::text),32),"
                 "repeat(md5((i+1)::text),625) FROM generate_series(1,256) g(i) ORDER BY i", "INSERT 0 256")
    wire.command("INSERT INTO grouped_indexed VALUES (NULL,5,NULL,NULL),(NULL,6,NULL,NULL),"
                 "(-9223372036854775808,7,NULL,NULL),(9223372036854775807,8,NULL,NULL)", "INSERT 0 4")
    wire.command("CREATE INDEX grouped_indexed_batch ON grouped_indexed(batch)", "CREATE INDEX")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    check_secondary_totals(wire, reference=reference)
    fields = [("batch", 20), ("n", 20)]
    rows = [("-11", "36"), ("-9", "36")]
    wire.query(SECONDARY_GROUP, rows=rows, fields=fields, tag="SELECT 2")
    narrow = "SELECT batch,sum(qty) AS n FROM grouped_indexed WHERE qty>=3 AND batch<-8 GROUP BY batch " \
             "HAVING batch IN (-11,-9,9223372036854775807) AND sum(qty)>32 ORDER BY batch DESC LIMIT 1"
    wire.query(narrow, rows=[("-9", "33")], fields=fields, tag="SELECT 1")
    base = "SELECT batch,sum(qty) AS n FROM grouped_indexed "
    short_range = base + "GROUP BY batch HAVING batch BETWEEN -11 AND -9 ORDER BY batch"
    wire.query(short_range, rows=[rows[0], ("-10", "36"), rows[1]], fields=fields, tag="SELECT 3")
    where_only = base + "WHERE batch IN (-11,-9) GROUP BY batch ORDER BY batch"
    wire.query(where_only, rows=rows, fields=fields, tag="SELECT 2")
    missing = base + "GROUP BY batch HAVING batch IN (900,901)"
    wire.query(missing, rows=[], fields=fields, tag="SELECT 0")
    nullable = base + "GROUP BY batch HAVING batch IS NULL OR batch=-11 ORDER BY batch"
    wire.query(nullable, rows=[rows[0], (None, "11")], fields=fields, tag="SELECT 2")
    ends = base + "GROUP BY batch HAVING batch IN (-9223372036854775808,9223372036854775807) ORDER BY batch"
    wire.query(ends, rows=[("-9223372036854775808", "7"), ("9223372036854775807", "8")],
               fields=fields, tag="SELECT 2")
    subtotal = base + "GROUP BY GROUPING SETS ((batch,qty),(batch)) HAVING batch=-11 ORDER BY qty NULLS LAST"
    wire.query(subtotal, rows=[("-11", str(i)) for i in range(1,9)] + [rows[0]], fields=fields, tag="SELECT 9")
    grand_total = base + "GROUP BY GROUPING SETS ((batch),()) " \
                  "HAVING batch=-11 OR grouping(batch)=1 ORDER BY batch"
    wire.query(grand_total, rows=[rows[0], (None, "1178")], fields=fields, tag="SELECT 2")
    wide = base + "GROUP BY batch HAVING batch BETWEEN -12 AND 19 ORDER BY batch LIMIT 2"
    wire.query(wide, rows=[("-12", "36"), rows[0]], fields=fields, tag="SELECT 2")
    if not reference:
        for sql, fetched, keys in ((SECONDARY_GROUP, 17, 3), (narrow, 16, 2), (short_range, 24, 3),
                                   (where_only, 16, 2), (missing, 0, 2), (subtotal, 8, 1), (ends, 2, 2)):
            plan = explain(wire, sql)
            assert "usedSecondaryKeys=true" in plan and f"heapRowsFetched={fetched}," in plan, plan
            assert f"lookupKeys={keys}," in plan, plan
        for sql in (nullable, grand_total, narrow.replace("qty>=3", "qty+1>3")):
            assert "IntegerSecondaryIndexKeys" not in explain(wire, sql)
        plan = explain(wire, wide)
        assert "usedSecondaryKeys=false" in plan and "heapGroupRowsRejected=4" in plan, plan
        text = "SELECT batch,sum(octet_length(details)) AS n FROM grouped_indexed GROUP BY batch HAVING batch=-11"
        assert "usedSecondaryKeys=true" in explain(wire, text)
        wire.command("SET work_mem='64kB'", "SET")
        wire.query(text, rows=[("-11", "160000")], fields=fields, tag="SELECT 1")
        plan = explain(wire, text)
        assert "usedSecondaryKeys=false" in plan and "heapGroupRowsRejected=252" in plan, plan
        wire.command("RESET work_mem", "RESET")
        wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
        wire.query(SECONDARY_GROUP, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
        assert "usedSecondaryKeys=false" in explain(wire, SECONDARY_GROUP)
        wire.command("ROLLBACK", "ROLLBACK")
    if wire.extended:
        sql = base + "GROUP BY batch HAVING batch IN ($1::integer,$2::integer) ORDER BY batch"
        name = b"secondary_group_bind"
        wire.check(sql, wire.exchange(wire.parse(sql, name, (23,23)) + wire.packet(b"S")), tag=None)
        for args, expected in (((-11,-9), rows), ((-9,-9), rows[1:]), ((-11,None), rows[:1])):
            values = tuple(None if value is None else struct.pack("!i", value) for value in args)
            packets = wire.bind(name, values, input_formats=(1,)) + wire.describe_portal() + wire.execute()
            wire.check(sql, wire.exchange(packets + wire.packet(b"S")), rows=expected, fields=fields,
                       tag=f"SELECT {len(expected)}")

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE grouped_indexed SET batch=40 WHERE batch=-9 AND qty=2", "UPDATE 1", b"T")
    wire.query(SECONDARY_TOTAL, rows=[("15", "70", "15")], fields=TOTAL_FIELDS, tag="SELECT 1", ready=b"T")
    wire.query(SECONDARY_GROUP, rows=[rows[0], ("-9", "34")], fields=fields, tag="SELECT 2", ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, SECONDARY_GROUP)
    wire.command("ROLLBACK", "ROLLBACK")

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(SECONDARY_GROUP, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
    peer.command("UPDATE grouped_indexed SET batch=40 WHERE batch=-11 AND qty=1", "UPDATE 1")
    wire.query(SECONDARY_TOTAL, rows=[("16", "72", "16")], fields=TOTAL_FIELDS, tag="SELECT 1", ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, SECONDARY_TOTAL)
    wire.query(SECONDARY_GROUP, rows=rows, fields=fields, tag="SELECT 2", ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, SECONDARY_GROUP)
    wire.command("COMMIT", "COMMIT")
    wire.query(SECONDARY_TOTAL, rows=[("15", "71", "15")], fields=TOTAL_FIELDS, tag="SELECT 1")
    wire.query(SECONDARY_GROUP, rows=[("-11", "35"), rows[1]], fields=fields, tag="SELECT 2")
    # One quantity matches 32 rows. Two batches together match only 15.
    wire.command("CREATE INDEX grouped_indexed_qty ON grouped_indexed(qty)", "CREATE INDEX")
    wire.command("ANALYZE grouped_indexed", "ANALYZE")
    two_indexes = SECONDARY_TOTAL + " AND qty=2"
    wire.query(two_indexes, rows=[("2", "4", "2")], fields=TOTAL_FIELDS, tag="SELECT 1")
    if not reference:
        plan = explain(wire, two_indexes)
        assert "keyColumn=batch," in plan and "heapRowsFetched=15," in plan, plan
    wire.command("CREATE TABLE grouped_partial(batch integer,qty integer)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_partial VALUES (4,7),(4,-2),(9,5)", "INSERT 0 3")
    wire.command("CREATE INDEX grouped_partial_batch ON grouped_partial(batch) WHERE qty>0", "CREATE INDEX")
    partial = "SELECT batch,sum(qty) AS n FROM grouped_partial GROUP BY batch HAVING batch=4"
    wire.query(partial, rows=[("4", "5")], fields=[("batch", 23), ("n", 20)], tag="SELECT 1")
    partial_total = "SELECT sum(qty) AS n FROM grouped_partial WHERE batch=4"
    wire.query(partial_total, rows=[("5",)], fields=[("n", 20)], tag="SELECT 1")
    if not reference:
        assert "IntegerSecondaryIndexKeys" not in explain(wire, partial)
        assert "IntegerSecondaryIndexKeys" not in explain(wire, partial_total)


def check_recovery(wire, server):
    wire.command("CREATE TABLE grouped_external(id integer PRIMARY KEY,label text,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_external VALUES(1,'left',repeat('🧪',5000)),(2,'right',repeat('汉',6800))",
                 "INSERT 0 2")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE grouped_external SET label='uncommitted' WHERE id=2", "UPDATE 1", b"T")
    wire.command("UPDATE grouped_range SET qty=0 WHERE id=125", "UPDATE 1", b"T")
    wire.command("UPDATE grouped_heap SET id=5 WHERE id=-8", "UPDATE 2", b"T")
    wire.command("UPDATE grouped_indexed SET batch=41 WHERE batch=-9 AND qty=1", "UPDATE 1", b"T")
    runner.restart_ours_after_crash(server, wire.client)
    wire.sock = server["sock"]
    ranked = GROUPED_RANGE + " ORDER BY n DESC,id DESC"
    wire.query(ranked, rows=[("125", "5")], fields=[("id", 23), ("n", 20)], tag="SELECT 1")
    assert "usedPrimaryKeyRange=true" in explain(wire, ranked)
    wire.query(HEAP_GROUP_TEXT, rows=[("-8", None)], fields=[("id", 21), ("n", 20)], tag="SELECT 1")
    indexed_rows = [("-11", "35"), ("-9", "36")]
    wire.query(SECONDARY_TOTAL, rows=[("15", "71", "15")], fields=TOTAL_FIELDS, tag="SELECT 1")
    assert "usedSecondaryKeys=true" in explain(wire, SECONDARY_TOTAL)
    wire.query(SECONDARY_GROUP, rows=indexed_rows, fields=[("batch", 20), ("n", 20)], tag="SELECT 2")
    assert "usedSecondaryKeys=true" in explain(wire, SECONDARY_GROUP)
    sql = "SELECT id,label,count(*) FROM grouped_external GROUP BY id,label,details ORDER BY id"
    page = sql + " LIMIT 1"
    arithmetic = "SELECT id,label,count(*) FROM grouped_external GROUP BY id,label,details HAVING id%2=0"
    having_page = "SELECT id,label,count(*) FROM grouped_external GROUP BY id,label,details " \
                  "HAVING id>=2 ORDER BY id LIMIT 1"
    expected = [("1", "left", "1"), ("2", "right", "1")]
    wire.query(sql, rows=expected, tag="SELECT 2")
    wire.query(page, rows=expected[:1], tag="SELECT 1")
    wire.query(arithmetic, rows=expected[1:], tag="SELECT 1")
    wire.query(having_page, rows=expected[1:], tag="SELECT 1")
    toast = Path(server["dir"]) / "info" / "grouped_external.toast.dt"
    hidden = toast.with_suffix(".hidden")
    heap_toast = toast.with_name("grouped_heap.toast.dt")
    heap_hidden = heap_toast.with_suffix(".hidden")
    indexed_toast = toast.with_name("grouped_indexed.toast.dt")
    toast_files = ((toast, hidden), (heap_toast, heap_hidden), (indexed_toast, indexed_toast.with_suffix(".hidden")))
    for original, saved in toast_files:
        assert original.is_file() and original.stat().st_size > 8192 and not saved.exists(), original
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")

    def hide_toast():
        for original, saved in toast_files:
            original.rename(saved)

    def restore_toast():
        for original, saved in toast_files:
            if saved.exists():
                saved.rename(original)

    try:
        runner.restart_ours_after_crash(server, wire.client, before_restart=hide_toast)
        wire.sock = server["sock"]
        wire.query(sql, rows=expected, tag="SELECT 2")
        wire.query(page, rows=expected[:1], tag="SELECT 1")
        wire.query(arithmetic, rows=expected[1:], tag="SELECT 1")
        wire.query(having_page, rows=expected[1:], tag="SELECT 1")
        wire.query(HEAP_GROUP_TEXT, rows=[("-8", None)], fields=[("id", 21), ("n", 20)], tag="SELECT 1")
        wire.query(HEAP_GROUP_TEXT.replace("id BETWEEN -8 AND -7", "id=4"), state="XX000", tag=None)
        wire.query(SECONDARY_TOTAL, rows=[("15", "71", "15")], fields=TOTAL_FIELDS, tag="SELECT 1")
        assert "usedSecondaryKeys=true" in explain(wire, SECONDARY_TOTAL)
        wire.query(SECONDARY_GROUP, rows=indexed_rows, fields=[("batch", 20), ("n", 20)], tag="SELECT 2")
        assert "usedSecondaryKeys=true" in explain(wire, SECONDARY_GROUP)
        wire.query("SELECT id,octet_length(details),count(*) FROM grouped_external GROUP BY id,details ORDER BY id",
                   state="XX000", tag=None)
        assert not toast.exists(), toast
    finally:
        if any(saved.exists() for _, saved in toast_files):
            runner.restart_ours_after_crash(server, wire.client, before_restart=restore_toast)
            wire.sock = server["sock"]
    wire.query("SELECT id,octet_length(details),count(*) FROM grouped_external GROUP BY id,details ORDER BY id",
               rows=[("1", "20000", "1"), ("2", "20400", "1")], tag="SELECT 2")
    wire.query(HEAP_GROUP_TEXT.replace("id BETWEEN -8 AND -7", "id=4"),
               rows=[("4", "40000")], fields=[("id", 21), ("n", 20)], tag="SELECT 1")


def main():
    reference = "--reference18" in sys.argv
    extended = "--extended" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
            peer = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(peer, user, database, password=password)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer, "alice", "info")
        wire = Wire(client, sock, extended)
        check_grouping(wire, reference=reference)
        check_group_arithmetic(wire, reference=reference)
        peer_wire = Wire(client, peer, extended)
        check_group_page(wire, peer_wire, reference=reference)
        check_group_range(wire, peer_wire, reference=reference)
        check_heap_group_filter(wire, peer_wire, reference=reference)
        check_group_secondary_index(wire, peer_wire, reference=reference)
        if not reference and os.getenv("GROUPED_PRIMARY_KEY_RECOVERY"):
            check_recovery(wire, server)
    print("Grouped primary key and dependent columns passed", "extended" if extended else "simple")


if __name__ == "__main__":
    main()
