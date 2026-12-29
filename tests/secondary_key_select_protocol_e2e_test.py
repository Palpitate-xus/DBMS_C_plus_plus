#!/usr/bin/env python3
"""Check integer index candidates, rechecks and pagination on ordinary reads."""

from contextlib import ExitStack
from pathlib import Path
import json
import socket
import struct
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


FIELDS = [("batch", 23), ("qty", 23)]
BASE = "SELECT batch,qty FROM batch_rows WHERE "
CHOSEN = BASE + "batch IN (3,10,3,NULL) AND qty>2 ORDER BY qty DESC,batch LIMIT 4 OFFSET 1"
PAGE = BASE + "batch IN (3,10,11) AND qty>=7 ORDER BY batch,qty DESC LIMIT 2 OFFSET 2"
PAGE_FIRST = [("10", "8"), ("10", "7")]
PAGE_MOVED = [("10", "7"), ("11", "8")]
FIRST = [("10", "8"), ("3", "7"), ("10", "7"), ("3", "6")]
MOVED = [("3", "7"), ("10", "7"), ("3", "6"), ("10", "6")]


def explain(wire, sql):
    frames = wire.send_statements("EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF) " + sql)
    rows, state, error, _, tag = runner.decode_wire_result(frames)
    assert state is None and tag == "EXPLAIN", (sql, state, error, tag)
    return "\n".join(row[0] for row in rows)


def indexed(wire, sql, rows, keys, demand=None):
    plan = explain(wire, sql)
    assert "usedSecondaryKeys=true" in plan and "keyColumn=batch," in plan, (sql, plan)
    assert f"heapRowsFetched={rows}," in plan and f"lookupKeys={keys}," in plan, (sql, plan)
    assert "Materialize" not in plan, plan
    if demand is not None:
        assert "orderedPrefixKeys=1" in plan and f"pageDemand={demand}," in plan, (sql, plan)
        assert "signedIndexRange=true" in plan and "orderedIndex=true" in plan, (sql, plan)
    else:
        assert "pageDemand=" not in plan, (sql, plan)


def counts(wire):
    rows, state, _, _, _ = runner.decode_wire_result(wire.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
    assert state is None
    entry = next(row for row in rows if row[0] == "batch_rows")
    return [int(value) for value in entry[1:5]]


EXTREMA = "SELECT min(batch) AS low,max(batch) AS high FROM batch_rows"
ENDS = [("low", 23), ("high", 23)]


def check_extrema(wire, reference):
    for sql, result, fields, probes, fetched in (
        (EXTREMA, ("-12", "19"), ENDS, 2, 16),
        (EXTREMA + " WHERE batch IN (-8,1,10,12) AND qty=7", ("-8", "12"), ENDS, 2, 16),
        (EXTREMA + " WHERE batch=10", ("10", "10"), ENDS, 2, 16),
        (EXTREMA + " WHERE batch>99", (None, None), ENDS, 2, 0),
        ("SELECT min(batch) FILTER (WHERE batch>=8) AS low, "
         "max(batch) FILTER (WHERE batch<=-7) AS high FROM batch_rows", ("8", "-7"), ENDS, 2, 16),
        ("SELECT min(batch) FILTER (WHERE batch>99) AS low, "
         "max(batch) FILTER (WHERE batch<0) AS high FROM batch_rows", (None, "-1"), ENDS, 2, 8),
        ("SELECT min(batch) AS low FROM batch_rows", ("-12",), [ENDS[0]], 1, 8),
        ("SELECT max(batch) AS high FROM batch_rows WHERE batch<10", ("9",), [ENDS[1]], 1, 8),
    ):
        if not reference:
            before = counts(wire)
        wire.query(sql, rows=[result], fields=fields, tag="SELECT 1")
        if not reference:
            delta = [b-a for a, b in zip(before, counts(wire))]
            assert delta == [0, 0, probes, fetched], (sql, delta)
            plan = explain(wire, sql)
            assert f"extremaProbes={probes}," in plan and f"heapRowsFetched={fetched}," in plan, plan
            assert "usedSecondaryKeys=true" in plan and "signedIndexRange=true" in plan, plan

    if wire.extended:
        sql = EXTREMA + " WHERE batch BETWEEN $1 AND $2"
        name = b"bounded_extrema"
        wire.check(sql, wire.exchange(wire.parse(sql, name, (23, 23)) + wire.packet(b"S")), tag=None)
        for low, high, expected in [(-50, 50, (-12, 19)), (2, 2, (2, 2)), (4, 3, (None, None)),
                                    (None, 4, (None, None)), (-3, 11, (-3, 11))]:
            def binary(n):
                return None if n is None else struct.pack("!i", n)

            frames = wire.exchange(wire.bind(name, [binary(low), binary(high)], input_formats=(1,), result_format=1)
                                   + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            assert wire.client.data_row_values(frames) == [[binary(n) for n in expected]], frames
            assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], frames

    # No endpoint can stand in for a complete input to COUNT.
    mixed = "SELECT min(batch) AS low,count(batch) AS n FROM batch_rows"
    wire.query(mixed, rows=[("-12", "256")], fields=[ENDS[0], ("n", 20)])
    wire.query(EXTREMA + " WHERE batch IS NULL", rows=[(None, None)], fields=ENDS)
    if not reference:
        assert "extremaProbes=" not in explain(wire, mixed)


def check(wire, peer, reference):
    wire.command("CREATE TABLE batch_rows(batch integer,qty integer,pad text,note text)", "CREATE TABLE")
    wire.command("INSERT INTO batch_rows SELECT (i-1)/8-12,1+(i-1)%8,repeat(md5(i::text),32),"
                 "repeat(md5((i+1)::text),625) FROM generate_series(1,256) g(i) ORDER BY i", "INSERT 0 256")
    wire.command("INSERT INTO batch_rows VALUES(NULL,7,NULL,NULL),(NULL,8,NULL,NULL)", "INSERT 0 2")
    wire.command("CREATE INDEX batch_rows_key ON batch_rows(batch)", "CREATE INDEX")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")

    check_extrema(wire, reference)

    def rows(sql, expected, fetched, keys, fields=FIELDS, demand=None):
        if not reference:
            before = counts(wire)
        wire.query(sql, rows=expected, fields=fields, tag=f"SELECT {len(expected)}")
        if not reference:
            delta = [b-a for a, b in zip(before, counts(wire))]
            assert delta == [0, 0, 1, fetched], (sql, delta, fetched)
            indexed(wire, sql, fetched, keys, demand)

    rows(CHOSEN, FIRST, 16, 2)
    rows(BASE + "batch IN (700,701) ORDER BY qty LIMIT 2", [], 0, 2)
    rows(BASE + "batch BETWEEN -11 AND -9 ORDER BY batch DESC,qty LIMIT 3",
         [("-9", str(q)) for q in (1, 2, 3)], 8, 1, demand=3)
    rows(PAGE, PAGE_FIRST, 16, 2, demand=4)
    rows(BASE + "batch IN (3,10,-9,-7,3,NULL) AND qty>6 ORDER BY batch,qty DESC LIMIT 3 OFFSET 2",
         [("-7", "8"), ("-7", "7"), ("3", "8")], 24, 3, demand=5)
    rows(BASE + "batch>=-9 AND qty>6 ORDER BY batch,qty LIMIT 3 OFFSET 2",
         [("-8", "7"), ("-8", "8"), ("-7", "7")], 24, 3, demand=5)
    rows(BASE + "batch<=10 ORDER BY batch DESC,qty DESC LIMIT 3",
         [("10", str(q)) for q in (8, 7, 6)], 8, 1, demand=3)
    rows(BASE + "batch IN (22,10,9,3) ORDER BY 1 DESC,2 LIMIT 2",
         [("10", "1"), ("10", "2")], 8, 2, demand=2)
    rows(BASE + "batch=3 OR batch BETWEEN -10 AND -9 ORDER BY batch DESC,qty LIMIT 1 OFFSET 8",
         [("-9", "1")], 16, 2, demand=9)
    rows(BASE + "batch IN (3,10) AND qty=8 ORDER BY batch LIMIT 2 OFFSET 4", [], 16, 2, demand=6)
    rows(BASE + "batch IN (3,10) ORDER BY batch,qty LIMIT 1 OFFSET 511", [], 16, 2, demand=512)
    rows(BASE + "batch IN (3,10) ORDER BY batch,qty LIMIT 1 OFFSET 512", [], 16, 2)
    rows("SELECT b.batch AS num,b.qty FROM batch_rows b WHERE b.batch IN (3,10) ORDER BY num DESC,qty LIMIT 1",
         [("10", "1")], 8, 1, [("num", 23), ("qty", 23)], demand=1)
    rows("SELECT qty AS batch,batch AS orig FROM batch_rows WHERE batch IN (3,10) "
         "ORDER BY batch DESC,orig LIMIT 2", [("8", "3"), ("8", "10")], 16, 2, [("batch", 23), ("orig", 23)])
    rows("SELECT batch FROM batch_rows WHERE batch IN (10,3,11) ORDER BY batch FETCH FIRST 2 ROWS WITH TIES",
         [("3",)] * 8, 8, 1, [("batch", 23)], demand=2)
    rows(BASE + "2<batch AND batch<=4 AND qty=3 ORDER BY batch", [("3", "3"), ("4", "3")], 16, 2)
    rows(BASE + "batch=-9 OR batch=10 ORDER BY qty DESC,batch LIMIT 2", [("-9", "8"), ("10", "8")], 16, 2)
    rows(BASE + "(batch IN (3,10) AND qty=1) OR (batch=10 AND qty>=7) ORDER BY batch,qty",
         [("3", "1"), ("10", "1"), ("10", "7"), ("10", "8")], 16, 2)
    rows("SELECT DISTINCT qty FROM batch_rows WHERE batch IN (3,10) ORDER BY qty DESC LIMIT 2",
         [("8",), ("7",)], 16, 2, [("qty", 23)])
    rows("SELECT b.qty AS units FROM batch_rows b WHERE b.batch IN (3,10) ORDER BY b.batch,b.qty LIMIT 2",
         [("1",), ("2",)], 8, 1, [("units", 23)], demand=2)
    rows("SELECT qty,octet_length(note) AS n FROM batch_rows WHERE batch=10 ORDER BY qty DESC LIMIT 1",
         [("8", "20000")], 8, 1, [("qty", 23), ("n", 23)])

    # SQL leaves peer order unspecified, including the last tied page.
    for sql, expected in (
        (BASE + "batch IN (10,3,10)", [[str(k), str(q)] for k in (10, 3) for q in range(1, 9)]),
        (BASE + "batch IN (3,10) ORDER BY qty DESC FETCH FIRST 1 ROW WITH TIES", [["10", "8"], ["3", "8"]]),
    ):
        if not reference:
            before = counts(wire)
        frames = wire.send_statements(sql)
        actual, state, _, names, tag, types = runner.decode_wire_result(frames, include_types=True)
        assert state is None and tag == f"SELECT {len(expected)}" and frames[-1] == (b"Z", b"I"), frames
        assert sorted(actual) == expected and list(zip(names, types)) == FIELDS, frames
        if not reference:
            assert [b-a for a, b in zip(before, counts(wire))] == [0, 0, 1, 16], sql
            indexed(wire, sql, 16, 2)

    nulls = BASE + "batch IS NULL OR batch=3 ORDER BY batch NULLS FIRST,qty LIMIT 3"
    wire.query(nulls, rows=[(None, "7"), (None, "8"), ("3", "1")], fields=FIELDS, tag="SELECT 3")
    other = BASE + "batch=10 OR qty=8 ORDER BY batch,qty LIMIT 2"
    wire.query(other, rows=[("-12", "8"), ("-11", "8")], fields=FIELDS, tag="SELECT 2")
    wide = BASE + "batch BETWEEN -12 AND 19 ORDER BY batch,qty LIMIT 1"
    rows(wide, [("-12", "1")], 8, 1, demand=1)
    # A broad unordered scan is still necessary. An incomplete search
    # through a long gap must not silently turn into an empty result.
    by_qty = BASE + "batch BETWEEN -12 AND 19 ORDER BY qty,batch LIMIT 1"
    gap = BASE + "batch>=-1000 ORDER BY batch,qty LIMIT 1"
    wire.query(by_qty, rows=[("-12", "1")], fields=FIELDS, tag="SELECT 1")
    rows(gap, [("-12", "1")], 8, 1, demand=1)
    # This suffix can fail on a later group and cannot be skipped.
    wire.query(BASE + "batch IN (3,10) ORDER BY batch,1/(batch-10) LIMIT 1", state="22012", tag=None)
    wire.query(BASE + "batch IN (3,10) AND qty/0>1 ORDER BY batch", state="22012", tag=None)
    wire.query(BASE + "batch IN (3,10) ORDER BY missing_column", state="42703", tag=None)
    if not reference:
        for sql in (nulls, other):
            assert "IntegerSecondaryIndexKeys" not in explain(wire, sql)
        assert "usedSecondaryKeys=false" in explain(wire, by_qty), by_qty
        wire.command("SET work_mem='64kB'", "SET")
        text = "SELECT octet_length(note) AS n FROM batch_rows WHERE batch IN (3,10) ORDER BY qty LIMIT 1"
        wire.query(text, rows=[("20000",)], fields=[("n", 23)], tag="SELECT 1")
        assert "usedSecondaryKeys=false" in explain(wire, text)
        big = "SELECT batch,note FROM batch_rows WHERE batch IN (3,10) ORDER BY batch,qty LIMIT 1"
        assert "usedSecondaryKeys=false" in explain(wire, big)
        wire.command("RESET work_mem", "RESET")
        wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
        wire.query(EXTREMA, rows=[("-12", "19")], fields=ENDS, ready=b"T")
        assert "usedSecondaryKeys=false" in explain(wire, EXTREMA)
        wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
        assert "usedSecondaryKeys=false" in explain(wire, CHOSEN)
        wire.query(PAGE, rows=PAGE_FIRST, fields=FIELDS, tag="SELECT 2", ready=b"T")
        assert "usedSecondaryKeys=false" in explain(wire, PAGE)
        wire.command("ROLLBACK", "ROLLBACK")

    if wire.extended:
        sql = BASE + "batch IN ($1,$2) ORDER BY batch,qty LIMIT 2"
        name = b"list_read"
        wire.check(sql, wire.exchange(wire.parse(sql, name, (23,23)) + wire.packet(b"S")), tag=None)
        for args, wanted in (((3,10), 3), ((-11,-11), -11), ((None,10), 10), ((None,None), None)):
            values = tuple(None if v is None else struct.pack("!i", v) for v in args)
            frames = wire.exchange(wire.bind(name, values, input_formats=(1,), result_format=1) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            expected = [] if wanted is None else [[struct.pack("!i", wanted), struct.pack("!i", q)] for q in (1,2)]
            assert wire.client.data_row_values(frames) == expected, frames
            assert [(f[0].decode(), f[3], f[6]) for f in wire.client.row_description_fields(frames)] == [
                ("batch", 23, 1), ("qty", 23, 1)]
            assert frames[-2:] == [(b"C", f"SELECT {len(expected)}\0".encode()), (b"Z", b"I")], frames

    # Reuse exactly the same query across DDL. A partial index on the
    # same column leaves out rows required by this page.
    wire.command("DROP INDEX batch_rows_key", "DROP INDEX")
    wire.command("CREATE INDEX batch_rows_some ON batch_rows(batch) WHERE qty<7", "CREATE INDEX")
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4")
    if not reference:
        assert "IntegerSecondaryIndexKeys" not in explain(wire, CHOSEN)
    wire.query(PAGE, rows=PAGE_FIRST, fields=FIELDS, tag="SELECT 2")
    if not reference:
        assert "IntegerSecondaryIndexKeys" not in explain(wire, PAGE)
    wire.query(EXTREMA + " WHERE qty=8", rows=[("-12", "19")], fields=ENDS)
    if not reference:
        assert "extremaProbes=" not in explain(wire, EXTREMA + " WHERE qty=8")
    wire.command("DROP INDEX batch_rows_some", "DROP INDEX")
    wire.command("CREATE INDEX batch_rows_key ON batch_rows(batch)", "CREATE INDEX")
    rows(CHOSEN, FIRST, 16, 2)

    update = "UPDATE batch_rows SET batch=99 WHERE batch=10 AND qty=8"
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command(update, "UPDATE 1", b"T")
    wire.query(EXTREMA, rows=[("-12", "99")], fields=ENDS, ready=b"T")
    wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4", ready=b"T")
    wire.query(PAGE, rows=PAGE_MOVED, fields=FIELDS, tag="SELECT 2", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
    wire.query(EXTREMA, rows=[("-12", "19")], fields=ENDS, ready=b"T")
    peer.command(update, "UPDATE 1")
    wire.query(EXTREMA, rows=[("-12", "19")], fields=ENDS, ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, EXTREMA)
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
    wire.query(PAGE, rows=PAGE_FIRST, fields=FIELDS, tag="SELECT 2", ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, CHOSEN)
        assert "usedSecondaryKeys=false" in explain(wire, PAGE)
    wire.command("COMMIT", "COMMIT")
    wire.query(EXTREMA, rows=[("-12", "99")], fields=ENDS)
    rows(CHOSEN, MOVED, 15, 2)
    rows(PAGE, PAGE_MOVED, 23, 3, demand=4)


CHOICE = "SELECT count(*) AS n FROM deliveries WHERE id BETWEEN 100 AND 800 AND ticket=725"


def check_estimate(wire, sql, column, candidates):
    def output(options):
        frames = wire.send_statements(f"EXPLAIN {options} {sql}")
        rows, state, error, _, tag = runner.decode_wire_result(frames)
        assert state is None and tag == "EXPLAIN", (sql, state, error, tag)
        return "\n".join(row[0] for row in rows)

    def nodes(node):
        yield node
        for child in node.get("children", []):
            yield from nodes(child)

    kind = "IntegerPrimaryKeyRange" if column == "id" else "IntegerSecondaryIndexKeys"
    plan = json.loads(output("(FORMAT JSON)"))["plan"]
    scan, = (n for n in nodes(plan) if n["nodeType"] == kind)
    assert scan["keyColumn"] == column and scan["cost"] > 0, plan
    assert "usedSecondaryKeys" not in scan and "usedPrimaryKeyRange" not in scan, plan
    assert abs(scan["rows"] - candidates) <= (1 if candidates > 1 else 0), plan
    count, = (n for n in nodes(plan) if n["nodeType"] == "StoredCount")
    assert count["rows"] == plan["rows"] == 1, plan
    text = output("")
    line, = (line for line in text.splitlines() if kind in line)
    assert f"keyColumn={column}" in line and "used" not in line, text
    assert f'cost={scan["cost"]}  rows={scan["rows"]}' in line, text
    actual = json.loads(output("(ANALYZE,TIMING OFF,FORMAT JSON)"))["plan"]
    measured, = (n for n in nodes(actual) if n["nodeType"] == kind)
    assert measured["rows"] == scan["rows"] and measured["cost"] == scan["cost"], actual
    assert measured["actualRows"] == candidates and actual["actualRows"] == 1, actual


def competing_indexes(wire, peer, reference):
    wire.command("CREATE TABLE deliveries(id integer PRIMARY KEY, region integer, ticket integer)", "CREATE TABLE")
    for start in range(0, 2048, 128):
        values = ",".join(f"({i},{i % 2},{i + 300})" for i in range(start, start + 128))
        wire.command("INSERT INTO deliveries VALUES " + values, "INSERT 0 128")
    wire.command("CREATE INDEX by_region ON deliveries(region)", "CREATE INDEX")
    wire.command("CREATE INDEX by_ticket ON deliveries(ticket)", "CREATE INDEX")
    wire.command("ANALYZE deliveries", "ANALYZE")

    def verify(sql, expected, column, fetched):
        wire.query(sql, rows=[(str(expected),)], fields=[("n", 20)])
        if not reference:
            plan = explain(wire, sql)
            if column == "id":
                assert "usedPrimaryKeyRange=true" in plan, plan
            else:
                assert "usedSecondaryKeys=true" in plan and f"keyColumn={column}," in plan, plan
            assert f"heapRowsFetched={fetched}," in plan, plan

    prefix = "SELECT count(*) AS n FROM deliveries WHERE "
    verify(CHOICE, 1, "ticket", 1)
    verify(CHOICE + " AND region=0", 0, "ticket", 1)
    verify(prefix + "id=425 AND ticket=725", 1, "id", 1)
    verify(prefix + "id BETWEEN 424 AND 450 AND region=1", 13, "id", 27)
    verify(prefix + "id BETWEEN 100 AND 800 AND ticket BETWEEN 720 AND 730", 11, "ticket", 11)
    # The range exceeds the point enumeration limit. The competing equality
    # matches half the table, so the range still visits fewer rows.
    condition = "region=1 AND ticket BETWEEN 680 AND 1060"
    verify(prefix + condition, 190, "ticket", 381)
    if not reference:
        check_estimate(wire, CHOICE, "ticket", 1)
        check_estimate(wire, prefix + condition, "ticket", 381)
        check_estimate(wire, prefix + "id=425 AND ticket=725", "id", 1)
    verify(prefix + "region=1 AND (ticket<306 OR ticket>=2344)", 5, "ticket", 10)
    verify("SELECT count(*) FILTER (WHERE ticket=725) AS n FROM deliveries "
           "WHERE id BETWEEN 100 AND 800", 1, "ticket", 1)
    # There are more than 256 ticket keys, so the cost must cover the
    # original intervals. Each second row fails the region check.
    page = "SELECT ticket FROM deliveries WHERE " + condition + " ORDER BY ticket"
    for suffix, tickets in ((" LIMIT 2", (681, 683)), (" DESC LIMIT 1 OFFSET 1", (1057,))):
        query = page + suffix
        wire.query(query, rows=[(str(ticket),) for ticket in tickets],
                   fields=[("ticket", 23)], tag=f"SELECT {len(tickets)}")
        if not reference:
            plan = explain(wire, query)
            assert "keyColumn=ticket," in plan and "pageDemand=2," in plan, plan
            assert "heapRowsFetched=4," in plan and "signedIndexRange=true" in plan, plan
    # The first match can be beyond the bounded list of legacy point keys.
    wire.query("SELECT ticket FROM deliveries WHERE " + condition +
               " AND id>=700 ORDER BY ticket LIMIT 2",
               rows=[("1001",), ("1003",)], fields=[("ticket", 23)], tag="SELECT 2")
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(CHOICE, rows=[("1",)], fields=[("n", 20)], ready=b"T")
    peer.command("UPDATE deliveries SET ticket=NULL WHERE id=425", "UPDATE 1")
    wire.query(CHOICE, rows=[("1",)], fields=[("n", 20)], ready=b"T")
    wire.command("COMMIT", "COMMIT")
    wire.query(CHOICE, rows=[("0",)], fields=[("n", 20)])
    wire.command("UPDATE deliveries SET ticket=725 WHERE id=425", "UPDATE 1")
    wire.command("ANALYZE deliveries", "ANALYZE")
    verify(CHOICE, 1, "ticket", 1)


def changed_distribution(wire, reference):
    # The same ticket now matches more rows than the entire primary range.
    wire.command("UPDATE deliveries SET ticket=725 WHERE id<=1000", "UPDATE 1001")
    wire.command("ANALYZE deliveries", "ANALYZE")
    for rebuild in (False, True):
        if rebuild:
            wire.command("REINDEX INDEX by_ticket", "REINDEX")
        wire.query(CHOICE, rows=[("701",)], fields=[("n", 20)])
        if not reference:
            plan = explain(wire, CHOICE)
            assert "usedPrimaryKeyRange=true" in plan and "heapRowsFetched=701," in plan, plan
            check_estimate(wire, CHOICE, "id", 701)


def recovery(wire, server):
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE batch_rows SET batch=99 WHERE batch=3 AND qty=7", "UPDATE 1", b"T")
    wire.command("UPDATE batch_rows SET batch=100 WHERE batch=4 AND qty=8", "UPDATE 1", b"T")
    wire.query(EXTREMA, rows=[("-12", "100")], fields=ENDS, ready=b"T")
    runner.restart_ours_after_crash(server, wire.client)
    wire.sock = server["sock"]
    wire.query(EXTREMA, rows=[("-12", "99")], fields=ENDS)
    assert "extremaProbes=2," in explain(wire, EXTREMA)
    wire.query(CHOICE, rows=[("1",)], fields=[("n", 20)])
    wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4")
    indexed(wire, CHOSEN, 15, 2)
    wire.query(PAGE, rows=PAGE_MOVED, fields=FIELDS, tag="SELECT 2")
    indexed(wire, PAGE, 23, 3, demand=4)
    wire.query(PEERS, rows=PEER_ROWS, fields=PEER_FIELDS, tag="SELECT 3")
    indexed(wire, PEERS, 150, 1, 3)
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    toast = Path(server["dir"]) / "info" / "batch_rows.toast.dt"
    hidden = toast.with_suffix(".hidden")
    assert toast.is_file() and toast.stat().st_size > 8192 and not hidden.exists()
    try:
        runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: toast.rename(hidden))
        wire.sock = server["sock"]
        wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4")
        indexed(wire, CHOSEN, 15, 2)
        assert not toast.exists()
    finally:
        if hidden.exists():
            runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: hidden.rename(toast))
            wire.sock = server["sock"]
    wire.query("SELECT octet_length(note) AS n FROM batch_rows WHERE batch IN (3,10) LIMIT 1",
               rows=[("20000",)], fields=[("n", 23)])


def sparse_boundaries(wire, reference):
    wire.command("CREATE TABLE spaced(batch bigint,qty integer,pad text)", "CREATE TABLE")
    wire.command("INSERT INTO spaced SELECT -i,i,repeat(md5(i::text),50) "
                 "FROM generate_series(1,1536) g(i)", "INSERT 0 1536")
    wire.command("INSERT INTO spaced VALUES (1000,1,''),(1300,2,''),"
                 "(9223372036854775807,3,''),(-9223372036854775808,4,'')", "INSERT 0 4")
    wire.command("CREATE INDEX spaced_batches ON spaced(batch)", "CREATE INDEX")
    fields = [("batch", 20), ("qty", 23)]
    sql = "SELECT min(batch) AS low,max(batch) AS high FROM spaced"
    wide = [("low", 20), ("high", 20)]
    wire.query(sql, rows=[("-9223372036854775808", "9223372036854775807")], fields=wide)
    wire.query(sql + " WHERE qty<=2", rows=[("-2", "1300")], fields=wide)
    if not reference:
        assert "extremaProbes=2," in explain(wire, sql)
    # The minimum is in the eighth or ninth distinct key group. Exceeding
    # the probe budget must restart the complete scan, even if one endpoint
    # of a pair was already found.
    for qty in (1530, 1529):
        low = f"SELECT min(batch) AS low FROM spaced WHERE qty={qty}"
        pair = sql + f" WHERE qty={qty}"
        wire.query(low, rows=[(str(-qty),)], fields=wide[:1])
        wire.query(pair, rows=[(str(-qty), str(-qty))], fields=wide)
        if not reference:
            plan = explain(wire, low)
            if qty == 1530:
                assert "extremaProbes=1," in plan and "heapRowsFetched=8," in plan, plan
            else:
                assert "usedSecondaryKeys=false" in plan, plan
            assert "usedSecondaryKeys=false" in explain(wire, pair)
    base = "SELECT batch,qty FROM spaced WHERE "
    for where, wanted, probes, demand in (
        ("batch>=1000 ORDER BY batch LIMIT 2", [("1000", "1"), ("1300", "2")], 2, 2),
        ("batch<=1300 ORDER BY batch DESC LIMIT 2", [("1300", "2"), ("1000", "1")], 2, 2),
        ("batch>=1045 ORDER BY batch LIMIT 1", [("1300", "2")], 1, 1),
        ("batch BETWEEN 900 AND 5000 ORDER BY qty DESC", [("1300", "2"), ("1000", "1")], 1, None),
        ("batch BETWEEN 2000 AND 50000 ORDER BY batch LIMIT 1", [], 1, 1),
        ("batch BETWEEN 900 AND 5000 OR batch>=100000 ORDER BY batch LIMIT 3",
         [("1000", "1"), ("1300", "2"), ("9223372036854775807", "3")], 4, 3),
        ("batch BETWEEN 9223372036854775805 AND 9223372036854775807 ORDER BY batch DESC LIMIT 1",
         [("9223372036854775807", "3")], 1, 1),
        ("batch BETWEEN -9223372036854775808 AND -9223372036854775806 ORDER BY batch LIMIT 1",
         [("-9223372036854775808", "4")], 1, 1),
    ):
        sql = base + where
        wire.query(sql, rows=wanted, fields=fields, tag=f"SELECT {len(wanted)}")
        if not reference:
            indexed(wire, sql, len(wanted), probes, demand)
    for sql, result, columns in (
        ("SELECT count(*) AS n FROM spaced WHERE batch BETWEEN 900 AND 5000", [("2",)], [("n", 20)]),
        ("SELECT qty,count(*) AS n FROM spaced WHERE batch BETWEEN 900 AND 5000 GROUP BY qty ORDER BY qty",
         [("1", "1"), ("2", "1")], [("qty", 23), ("n", 20)]),
    ):
        wire.query(sql, rows=result, fields=columns, tag=f"SELECT {len(result)}")
        if not reference:
            plan = explain(wire, sql)
            assert "signedIndexRange=true" in plan and "heapRowsFetched=2," in plan, (sql, plan)

    # Physical endpoints are hidden from this role. Both results must be
    # computed from visible rows, even if the index is present.
    wire.command("CREATE ROLE spaced_reader", "CREATE ROLE")
    wire.command("GRANT SELECT ON spaced TO spaced_reader", "GRANT")
    wire.command("ALTER TABLE spaced ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command("CREATE POLICY visible_middle ON spaced FOR SELECT USING (qty=1)", "CREATE POLICY")
    wire.command("SET ROLE spaced_reader", "SET")
    wire.query("SELECT min(batch) AS low,max(batch) AS high FROM spaced", rows=[("-1", "1000")], fields=wide)
    wire.command("RESET ROLE", "RESET")


PEERS = ("SELECT batch,qty FROM peers WHERE batch BETWEEN -30000 AND 30000 AND qty>=245 "
         "ORDER BY batch DESC,qty DESC LIMIT 3")
PEER_ROWS = [("12345", "250"), ("12345", "249"), ("12345", "248")]
PEER_FIELDS = [("batch", 21), ("qty", 23)]


def split_peer_group(wire, reference):
    # Populate an empty index, then force a group to span several leaves.
    wire.command("CREATE TABLE peers(batch smallint,qty integer,pad text)", "CREATE TABLE")
    wire.command("CREATE INDEX peer_batches ON peers(batch DESC)", "CREATE INDEX")
    wire.command("INSERT INTO peers SELECT -20000,i,repeat('x',256) FROM generate_series(1,768) g(i)", "INSERT 0 768")
    wire.command("INSERT INTO peers SELECT 12345,i,repeat('a',256) FROM generate_series(1,250) g(i)", "INSERT 0 250")
    wire.command("INSERT INTO peers VALUES(NULL,999,NULL)", "INSERT 0 1")
    wire.query(PEERS, rows=PEER_ROWS, fields=PEER_FIELDS, tag="SELECT 3")
    if not reference:
        indexed(wire, PEERS, 250, 1, 3)
        # A peer group that exceeds work_mem cannot be accepted in part.
        wire.command("SET work_mem='64kB'", "SET")
        both = "SELECT min(batch) AS low,max(batch) AS high FROM peers"
        wire.query(both, rows=[("-20000", "12345")], fields=[("low", 21), ("high", 21)])
        assert "usedSecondaryKeys=false" in explain(wire, both)
        wire.command("RESET work_mem", "RESET")
    wire.command("DELETE FROM peers WHERE batch=12345 AND qty BETWEEN 50 AND 149", "DELETE 100")
    wire.command("REINDEX INDEX peer_batches", "REINDEX")
    wire.query(PEERS, rows=PEER_ROWS, fields=PEER_FIELDS, tag="SELECT 3")
    if not reference:
        indexed(wire, PEERS, 150, 1, 3)
    maximum = "SELECT max(batch) AS high FROM peers WHERE qty=248"
    wire.query(maximum, rows=[("12345",)], fields=[("high", 21)])
    if not reference:
        plan = explain(wire, maximum)
        assert "extremaProbes=1," in plan and "heapRowsFetched=150," in plan, plan
    ties = ("SELECT batch FROM peers WHERE batch>=0 ORDER BY batch "
            "FETCH FIRST 1 ROW WITH TIES")
    wire.query(ties, rows=[("12345",)] * 150, fields=[("batch", 21)], tag="SELECT 150")
    if not reference:
        indexed(wire, ties, 150, 1, 1)


def main():
    reference = "--reference18" in sys.argv
    extended = "--extended" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, db, password=password)
            runner.verify_reference_version(client, sock)
            peer = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(peer, user, db, password=password)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer, "alice", "info")
        wire = Wire(client, sock, extended)
        check(wire, Wire(client, peer, extended), reference)
        sparse_boundaries(wire, reference)
        split_peer_group(wire, reference)
        competing_indexes(wire, Wire(client, peer, extended), reference)
        if not reference:
            recovery(wire, server)
        changed_distribution(wire, reference)
    print("Secondary integer reads passed", "extended" if extended else "simple")


if __name__ == "__main__":
    main()
