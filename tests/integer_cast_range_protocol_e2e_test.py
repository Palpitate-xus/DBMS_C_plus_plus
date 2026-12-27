#!/usr/bin/env python3
"""Check integer range scans and IN lists against actual visits and PostgreSQL."""
import json
import random
import struct

from compat.numeric_type_review import Review
from incoming_foreign_key_lock_protocol_e2e_test import peer_socket
from integer_parameter_cast_index_protocol_e2e_test import scan_counts
from session_setting_functions_protocol_e2e_test import Wire, runner


def check_width(w, local, keyword, typename, oid, encoding):
    table = "range_" + typename
    w.command(f"CREATE TABLE {table}(k {keyword} PRIMARY KEY, n integer)", "CREATE TABLE")
    w.command(f"INSERT INTO {table} SELECT i, i FROM generate_series(-512,511) AS g(i)", "INSERT 0 1024")

    def check(predicate, keys, *, order="DESC", limit=2, offset=0, inputs=None,
              fmt=0, indexed=True, ready=b"I"):
        sql = f"SELECT n FROM {table} WHERE {predicate} ORDER BY k {order}"
        if limit is not None:
            sql += f" LIMIT {limit}"
        if offset:
            sql += f" OFFSET {offset}"
        before = scan_counts(w, table) if local else None
        if inputs is None:
            w.query(sql, rows=[(str(i),) for i in keys], fields=[("n", 23)],
                    tag=f"SELECT {len(keys)}", ready=ready)
        else:
            args = [None if i is None else struct.pack(encoding, i) if fmt else str(i).encode() for i in inputs]
            messages = w.exchange(w.bind(b"page", args, fmt, input_formats=(fmt,)) +
                                  w.describe_portal() + w.execute() + w.packet(b"S"))
            label = sql, inputs, fmt
            assert b"".join(k for k, _ in messages) == b"2T" + b"D" * len(keys) + b"CZ", (label, messages)
            field, = w.client.row_description_fields(messages)
            assert field[0] == b"n" and field[1] and field[2:] == (2, 23, 4, -1, fmt), (label, field)
            expected = [[struct.pack("!i", i) if fmt else str(i).encode()] for i in keys]
            assert w.client.data_row_values(messages) == expected, (label, messages)
            assert messages[-2:] == [(b"C", f"SELECT {len(keys)}\0".encode()), (b"Z", ready)], label
        if local and indexed is not None:
            delta = tuple(a - b for a, b in zip(scan_counts(w, table), before))
            if indexed:
                expected = (0, 0, 1, len(keys) + offset)
                assert delta == expected, (sql, inputs, delta, expected)
            else:
                assert delta[0] == 1 and delta[2:] == (0, 0), (sql, delta)

    # The compact receiver used to scan every row for ordinary comparisons
    # while EXPLAIN could report an index for an equivalent BETWEEN.
    check("k >= 437 AND k < 447", list(range(437, 447)), limit=None, order="ASC")
    check("447 > k AND 437 <= k", list(range(446, 436, -1)), limit=None)
    check("k BETWEEN 437 AND 446", list(range(437, 447)), limit=None, order="ASC")
    check("k > 508", [511, 510, 509], limit=None)
    check("510 <= k", [511, 510], limit=None)
    check("k < 5 AND k >= 5", [], limit=None)
    check("k > 498 AND k <= 503 AND k >= 502", [503, 502], limit=None)
    check("k > 498 AND k <= 503 AND n IS NOT NULL", [503, 502, 501, 500, 499], limit=None)
    check("k > 498 AND k <= 503 AND n <> 501", [503, 502, 500, 499], limit=None, indexed=False)
    # A range spanning most heap pages must keep all qualifying rows on fallback.
    check("k < 500", list(range(499, -513, -1)), limit=None, indexed=False)
    before = scan_counts(w, table) if local else None
    sql = f"SELECT n FROM {table} WHERE k >= 504 AND k < 508"
    rows, state, _, _, tag = runner.decode_wire_result(w.send_statements(sql))
    assert state is None and tag == "SELECT 4" and sorted(rows) == [[str(i)] for i in range(504, 508)], rows
    if local:
        delta = tuple(a - b for a, b in zip(scan_counts(w, table), before))
        assert delta == (0, 0, 1, 4), (sql, delta)

    check(f"k >= 504::{keyword}", [511, 510])
    check(f"""'-9'::"pg_catalog"."{typename}" < k""", [-7, -6], order="ASC", offset=1)
    check(f"k BETWEEN '-4'::{keyword} AND 0::{keyword}", [-1, -2], offset=1)
    check(f"k BETWEEN SYMMETRIC 7::{keyword} AND 2::{keyword}", [2, 3], order="ASC")
    check(f"k NOT BETWEEN 0::{keyword} AND 510::{keyword}", [511, -1])
    check(f"k >= 5::{keyword} AND k < 9::pg_catalog.{typename}", [8, 7])
    check(f"k = 1::{keyword} OR k = 6::{keyword} OR k = 1::{keyword}", [6, 1])
    check(f"k IN (6::{keyword}, NULL::{keyword}, 7::{keyword}, 6::{keyword})", [7, 6])
    check(f"k IN (CAST(6 AS {keyword}), 8::{keyword}, 9)", [9, 8, 6], limit=None)
    check("k IN (6,8,9,8,NULL)", [6, 8, 9], limit=None, order="ASC")
    check("k >= 510::bigint AND k <= 32767::smallint", [511, 510])
    check("k IN (NULL::integer, NULL::bigint)", [], indexed=None)
    w.query(f"SELECT n FROM {table} WHERE k NOT IN (0::{keyword}, NULL::{keyword}) LIMIT 2",
            rows=[], fields=[("n", 23)], tag="SELECT 0")
    # EXPLAIN has a separate entry point. Without LIMIT it used to run a
    # different plan from the ordinary IN query even with the same data.
    for clause, node_type, count in (
            ("k >= 437 AND k < 447 ORDER BY k", "IntegerPrimaryKeyRange", 10),
            ("447 > k AND 437 <= k ORDER BY k DESC", "IntegerPrimaryKeyRange", 10),
            ("k BETWEEN 437 AND 446 ORDER BY k", "IntegerPrimaryKeyRange", 10),
            ("k > 508", "IntegerPrimaryKeyRange", 3),
            ("k IN (6,8,9,8,NULL) ORDER BY k", "IntegerPrimaryKeyRange", 3),
            (f"k IN (6::{keyword}, NULL::{keyword}, 9::{keyword}) ORDER BY k DESC LIMIT 2",
             "IntegerPrimaryKeyPage", 2)):
        statement = ("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF, SUMMARY OFF, BUFFERS OFF) "
                     f"SELECT n FROM {table} WHERE {clause}")
        rows, state, message, _, tag = runner.decode_wire_result(w.send_statements(statement))
        assert state is None and tag == "EXPLAIN", (statement, state, message)
        plan = json.loads(rows[0][0])
        if not local:
            assert plan[0]["Plan"]["Actual Rows"] == count, plan
            continue
        pending = [plan["plan"]]
        scans = []
        while pending:
            node = pending.pop()
            if node["nodeType"] == node_type:
                scans.append(node)
            if node["nodeType"] == "TableScan":
                assert not node.get("actualRows", 0), node
            pending.extend(node["children"])
        assert len(scans) == 1, plan
        assert int(scans[0]["indexEntries"]) == int(scans[0]["heapRowsFetched"]) == count, scans
        if node_type == "IntegerPrimaryKeyRange":
            assert scans[0]["rows"] == count, scans

    for template, samples in (
            (f"k BETWEEN $1::{keyword} AND $2::pg_catalog.{typename}",
             [((-6, 2), [2, 1]), ((511, 511), [511]), ((1, 4), [4, 3])]),
            (f"k IN ($1::{keyword}, $2::{keyword}, $1::{keyword})",
             [((2, 7), [7, 2]), ((8, 8), [8]), ((None, -4), [-4]), ((11, None), [11])])):
        sql = f"SELECT n FROM {table} WHERE {template} ORDER BY k DESC LIMIT 2"
        frames = w.exchange(w.parse(sql, b"page", (oid, oid)) + w.packet(b"S"))
        assert frames == [(b"1", b""), (b"Z", b"I")], (sql, frames)
        for fmt in (0, 1):
            for inputs, keys in samples:
                check(template, keys, inputs=inputs, fmt=fmt)
        messages = w.exchange(w.packet(b"C", b"Spage\0") + w.packet(b"S"))
        assert messages == [(b"3", b""), (b"Z", b"I")], messages
    # One Parse, multiple text and binary Binds. A prior execution's
    # bounds and scan counts must not leak into the next portal.
    template = "k >= $1 AND k < $2"
    sql = f"SELECT n FROM {table} WHERE {template} ORDER BY k DESC"
    frames = w.exchange(w.parse(sql, b"page", (oid, oid)) + w.packet(b"S"))
    assert frames == [(b"1", b""), (b"Z", b"I")], (sql, frames)
    for fmt in (0, 1):
        for a, b in [(437, 447), (-4, 2), (5, 5), (8, 10)]:
            check(template, list(range(b - 1, a - 1, -1)), limit=None, inputs=(a, b), fmt=fmt)
    messages = w.exchange(w.packet(b"C", b"Spage\0") + w.packet(b"S"))
    assert messages == [(b"3", b""), (b"Z", b"I")], messages
    w.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
    check("k >= 509 AND k < 512", [511, 510, 509], limit=None, indexed=False, ready=b"T")
    check(f"k IN (6::{keyword}, 9::{keyword})", [9, 6], indexed=False, ready=b"T")
    w.command("ROLLBACK", "ROLLBACK")


def check_bigint_edges(w):
    # Deliberately scramble heap order. Compare with Python's exact integers,
    # including adjacent keys that would be equal after conversion to double.
    keys = [-2**63, -2**63 + 1, -2**31 - 1, -2**31, -32769, -32768, -2, -1, 0, 1, 2,
            32767, 32768, 2**31 - 1, 2**31, 2**63 - 2, 2**63 - 1]
    rng = random.Random(20261226)
    shuffled = keys.copy()
    rng.shuffle(shuffled)
    w.command("CREATE TABLE edges(k bigint PRIMARY KEY)", "CREATE TABLE")
    w.command("INSERT INTO edges VALUES " + ",".join(f"('{i}')" for i in shuffled), "INSERT 0 17")

    def cast(i):
        target = rng.choice(["bigint", "pg_catalog.int8", '"pg_catalog"."int8"'])
        if i is None:
            return "NULL::" + target
        return rng.choice([f"'{i}'::{target}", f"CAST('{i}' AS {target})", f"'{i}'::{target}::bigint"])

    for i in range(120):
        a, b, c, d = rng.sample(keys, 4)
        if i % 6 == 0:
            predicate = f"k BETWEEN {cast(a)} AND {cast(b)}"
            hits = [k for k in keys if a <= k <= b]
        elif i % 6 == 1:
            predicate = f"k IN ({cast(a)}, {cast(b)}, {cast(None)}, {cast(a)}, {cast(c)})"
            hits = [k for k in keys if k in (a, b, c)]
        elif i % 6 == 2:
            predicate = f"{cast(a)} >= k OR k > {cast(b)}"
            hits = [k for k in keys if k <= a or k > b]
        elif i % 6 == 3:
            predicate = f"k NOT BETWEEN SYMMETRIC {cast(a)} AND {cast(b)}"
            hits = [k for k in keys if not min(a, b) <= k <= max(a, b)]
        elif i % 6 == 4:
            predicate = f"(k <= {cast(a)} OR k > {cast(b)}) AND k >= {cast(c)}"
            hits = [k for k in keys if (k <= a or k > b) and k >= c]
        else:
            predicate = f"k IN ({cast(a)}, {cast(b)}, {cast(c)}, {cast(d)}) AND k < {cast(c)}"
            hits = [k for k in keys if k in (a, b, c, d) and k < c]
        direction = "DESC" if rng.randrange(2) else "ASC"
        limit, offset = rng.randint(1, 7), rng.randint(0, 3)
        sql = f"SELECT k FROM edges WHERE {predicate} ORDER BY k {direction} LIMIT {limit} OFFSET {offset}"
        hits.sort(reverse=direction == "DESC")
        rows = [(str(v),) for v in hits[offset:offset + limit]]
        w.query(sql, rows=rows, fields=[("k", 20)], tag=f"SELECT {len(rows)}")


def check_range_estimates(w):
    w.command("CREATE TABLE spaced(k bigint PRIMARY KEY, n integer)", "CREATE TABLE")
    # Keep the initial insert below the default auto_analyze threshold (50).
    w.command("INSERT INTO spaced SELECT i*10,i FROM generate_series(1,40) AS g(i)", "INSERT 0 40")

    def estimate(clause, expected):
        sql = f"EXPLAIN (FORMAT JSON) SELECT n FROM spaced WHERE {clause} ORDER BY k"
        rows, state, message, _, tag = runner.decode_wire_result(w.send_statements(sql))
        assert state is None and tag == "EXPLAIN", (sql, state, message)
        plan = json.loads(rows[0][0])["plan"]
        assert plan["rows"] == expected, (sql, plan)

    # EXPLAIN without execution can cap a unique range even before ANALYZE.
    before = scan_counts(w, "spaced")
    bounds = "k >= 100 AND k < 120"
    estimate(bounds, 20)
    estimate("k > 9223372036854775804", 3)
    estimate("k < '-9223372036854775805'::bigint", 3)
    estimate("k < 5 AND k >= 5", 1)
    estimate("(k BETWEEN 101 AND 110) OR (k BETWEEN 108 AND 115)", 15)
    assert scan_counts(w, "spaced") == before
    w.command("ANALYZE spaced", "ANALYZE")
    estimate(bounds, 2)
    sql = f"EXPLAIN ANALYZE SELECT n FROM spaced WHERE {bounds} ORDER BY k"
    rows, state, message, _, tag = runner.decode_wire_result(w.send_statements(sql))
    assert state is None and tag == "EXPLAIN", (sql, state, message)
    line, = (row[0] for row in rows if "IntegerPrimaryKeyRange" in row[0])
    assert line.split().count("rows=2") == 2, line


def check_forward_portals(w, order):
    # Interleave two suspended portals over the same statement. Neither
    # cursor can borrow a previous input row from the other after resume.
    sql = "SELECT k FROM range_int8 WHERE k < $1 ORDER BY " + order
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SET LOCAL work_mem='64kB'", "SET", b"T")
    packets = w.parse(sql, b"forward", (20,))
    cases = [(b"text", 3501, 0), (b"binary", 3492, 1)]
    for name, upper, fmt in cases:
        param = struct.pack("!q", upper) if fmt else str(upper).encode()
        body = name + b"\0forward\0" + struct.pack("!HHHi", 1, fmt, 1, len(param))
        packets += w.packet(b"B", body + param + struct.pack("!HH", 1, fmt))
    frames = w.exchange(packets + w.packet(b"S"))
    assert frames == [(b"1", b""), (b"2", b""), (b"2", b""), (b"Z", b"T")], frames
    start = -512
    for chunk in (1, 63, 211, 0):
        for name, upper, fmt in cases:
            stop = start + chunk if chunk else upper
            frames = w.exchange(w.packet(b"E", name + b"\0" + struct.pack("!I", chunk)) + w.packet(b"S"))
            values = [[struct.pack("!q", i) if fmt else str(i).encode()] for i in range(start, stop)]
            assert w.client.data_row_values(frames) == values, (name, start, stop)
            end = (b"s", b"") if chunk else (b"C", f"SELECT {len(values)}\0".encode())
            assert frames[-2:] == [end, (b"Z", b"T")], frames[-2:]
        start += chunk
    w.command("COMMIT", "COMMIT")
    assert w.exchange(w.packet(b"C", b"Sforward\0") + w.packet(b"S")) == [(b"3", b""), (b"Z", b"I")]


def check_forward_payload(w, local):
    w.command("CREATE TABLE wide_rows(k integer PRIMARY KEY, n integer, payload text)", "CREATE TABLE")
    for start in range(0, 2048, 128):
        values = ",".join(f"({i},{i % 37 if i % 5 else 'NULL'},'{str(i % 10) * 640}')"
                          for i in range(start, start + 128))
        w.command("INSERT INTO wide_rows VALUES " + values, "INSERT 0 128")

    def explain(sql):
        statement = "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + sql
        rows, state, message, _, tag = runner.decode_wire_result(w.send_statements(statement))
        assert state is None and tag == "EXPLAIN", (statement, state, message)
        pending = [json.loads(rows[0][0])["plan"]]
        nodes = []
        while pending:
            node = pending.pop()
            nodes.append(node)
            pending.extend(node["children"])
        return nodes

    w.command("SET work_mem='4MB'", "SET")
    base = " FROM wide_rows WHERE k < 1900"
    sql = "SELECT k" + base + " ORDER BY k"
    w.query(sql, rows=[(str(i),) for i in range(1900)], tag="SELECT 1900")
    if local:
        sort, = [n for n in explain(sql) if n["nodeType"] == "TypedSort"]
        assert sort["sortMethod"] == "memory" and sort["sortPayload"] == "single datum", sort
        source, = [n for n in explain("SELECT k" + base) if n["nodeType"] == "Table Input"]
        assert source["retainedInputRows"] == "0", source

    w.command("SET work_mem='64kB'", "SET")
    keys = sorted(range(1900), key=lambda i: (i % 5 == 0, i % 37 if i % 5 else 0, i))
    sql = "SELECT k, n" + base + " ORDER BY n NULLS LAST, k"
    w.query(sql, rows=[(str(i), str(i % 37) if i % 5 else None) for i in keys], tag="SELECT 1900")
    if local:
        sort, = [n for n in explain(sql) if n["nodeType"] == "TypedSort"]
        assert sort["sortMethod"] == "external merge" and sort["sortPayload"] == "keys and output", sort
        assert sort.get("sortValuesPerRow") == "2", sort

    # The hidden key and repeated output reference occupy two slots.
    # Compare both memory and external merge, including tied NULLs.
    for budget, method in (("4MB", "memory"), ("64kB", "external merge")):
        w.command(f"SET work_mem='{budget}'", "SET")
        sql = "SELECT k AS v" + base + " ORDER BY n NULLS LAST, v, v DESC"
        w.query(sql, rows=[(str(i),) for i in keys], fields=[("v", 23)], tag="SELECT 1900")
        if local:
            sort, = [n for n in explain(sql) if n["nodeType"] == "TypedSort"]
            assert sort["sortMethod"] == method and sort["sortValuesPerRow"] == "2", sort
        sql = ("SELECT n, k % 3 AS v" + base +
               " ORDER BY n DESC NULLS FIRST, v OFFSET 20 FETCH NEXT 50 ROWS WITH TIES")
        values = [(str(i % 37) if i % 5 else None, str(i % 3))
                  for i in sorted(keys, key=lambda i: (i % 5 != 0, -(i % 37) if i % 5 else 0, i % 3))]
        end = 70
        while end < len(values) and values[end] == values[end - 1]:
            end += 1
        w.query(sql, rows=values[20:end], tag=f"SELECT {end - 20}")

    # The selected value doubles as the key. Include ties across the
    # page boundary, with NULLs sorted at either end of the merged runs.
    for desc, nulls in (("ASC", "LAST"), ("DESC", "FIRST")):
        sql = f"SELECT n AS v{base} ORDER BY v {desc} NULLS {nulls} OFFSET 20 FETCH NEXT 50 ROWS WITH TIES"
        values = [str(i % 37) if i % 5 else None for i in keys]
        if desc == "DESC":
            values.reverse()
        end = 70
        while end < len(values) and values[end] == values[end - 1]:
            end += 1
        w.query(sql, rows=[(i,) for i in values[20:end]], fields=[("v", 23)], tag=f"SELECT {end - 20}")
        if local:
            sort, = [n for n in explain(sql) if n["nodeType"] == "TypedSort"]
            assert sort["sortMethod"] == "external merge" and sort["sortPayload"] == "single datum", sort

    # Uncomputed output still needs the original row after the external merge.
    sql = "SELECT k, payload" + base + " ORDER BY k"
    w.query(sql, rows=[(str(i), str(i % 10) * 640) for i in range(1900)], tag="SELECT 1900")
    if local:
        sort, = [n for n in explain(sql) if n["nodeType"] == "TypedSort"]
        assert sort["sortMethod"] == "external merge" and "sortPayload" not in sort, sort
    w.command("CREATE SEQUENCE forward_calls", "CREATE SEQUENCE")
    sql = "SELECT k, nextval('forward_calls')" + base + " ORDER BY n NULLS LAST, k LIMIT 5 OFFSET 20"
    w.query(sql, rows=[(str(k), str(i)) for i, k in enumerate(keys[20:25], 21)], tag="SELECT 5")
    w.query("SELECT nextval('forward_calls')", rows=[("26",)])

    # The root moves forward, but each left row must see the same right rows.
    w.command("CREATE TABLE replay(k integer)", "CREATE TABLE")
    w.command("INSERT INTO replay VALUES (1),(1),(2),(NULL),(5)", "INSERT 0 5")
    matches = [("1", "2"), ("1", "2"), ("1", "5"), ("1", "5"), ("2", "5")]
    for kind, extra in (("JOIN", []), ("LEFT JOIN", [("5", None), (None, None)]),
                        ("RIGHT JOIN", [(None, "1"), (None, "1"), (None, None)])):
        sql = f"SELECT a.k,b.k FROM replay a {kind} replay b ON a.k < b.k ORDER BY a.k,b.k"
        w.query(sql, rows=matches + extra, tag=f"SELECT {len(matches + extra)}")
        if local:
            join, = [n for n in explain(sql) if n["nodeType"] == "MaterializedNestedLoopJoin"]
            assert join["retainedInputRows"] == "0", join
            left, right = join["children"]
            for source in (left, right):
                assert source["nodeType"] == "Materialize" and source["retainedInputRows"] == "5", source
                scan, = source["children"]
                assert scan["nodeType"] == "TableScan" and scan["actualRows"] == 5, scan
            assert right["actualRows"] >= 25, right
    w.query("SELECT * FROM replay a FULL JOIN replay b ON a.k < b.k", state="0A000", tag=None)
    w.command("RESET work_mem", "RESET")


def check_range_sort(w, local, *, after_restart=False):
    # Full-range reads can fall back to heap order. Only compare evaluated
    # keys, never infer the input order from the presence of the index.
    def check(descending, first, method, counter=None, upper=3584):
        order = "DESC" if descending else "ASC"
        sql = f"SELECT k FROM range_int8 WHERE k < {upper} ORDER BY k {order}"
        keys = range(upper - 1, first - 1, -1) if descending else range(first, upper)
        w.query(sql, rows=[(str(i),) for i in keys], fields=[("k", 20)], tag=f"SELECT {len(keys)}")
        if not local:
            return
        statement = "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + sql
        rows, state, message, _, tag = runner.decode_wire_result(w.send_statements(statement))
        assert state is None and tag == "EXPLAIN", (statement, state, message)
        pending = [json.loads(rows[0][0])["plan"]]
        nodes = {}
        while pending:
            node = pending.pop()
            nodes[node["nodeType"]] = node
            pending.extend(node["children"])
        assert nodes["IntegerPrimaryKeyRange"]["usedPrimaryKeyRange"] == "false", nodes
        assert "Materialize" not in nodes and nodes["Table Input"]["retainedInputRows"] == "0", nodes
        assert nodes["TypedSort"].get("sortPayload") == "single datum", nodes["TypedSort"]
        sort = nodes["TypedSort"]
        assert "presortedInput" not in sort and sort["sortMethod"] == method, sort
        if counter:
            assert int(sort.get(counter, 0)) > 0, sort
        if counter == "joinedBatches" and first == -512:
            assert int(sort["orderedBatches"]) == int(sort[counter]) + 1, sort

    if not after_restart:
        w.command("SET work_mem='64kB'", "SET")
        check(False, -512, "memory", "orderedBatches", upper=512)
        # The smaller representation now keeps all 1,024 keys in memory.
        # Exercise real external merges and suspended portals with 4,096.
        w.command("INSERT INTO range_int8 SELECT i,i FROM generate_series(512,3583) AS g(i)", "INSERT 0 3072")
        check_forward_portals(w, "k")
        check_forward_portals(w, "n, k DESC, k")
        w.command("SET work_mem='16MB'", "SET")
        check(False, -512, "memory", "orderedBatches")
        check(True, -512, "memory", "reversedBatches")
        w.command("SET work_mem='64kB'", "SET")
        check(False, -512, "external merge", "joinedBatches")
        # The smallest key arrives last. Already joined batches must still
        # participate in the merge, including after a crash and recovery.
        w.command("INSERT INTO range_int8 VALUES (-513, -513)", "INSERT 0 1")
    else:
        w.command("SET work_mem='64kB'", "SET")
    check(False, -513, "external merge", "joinedBatches")
    check(True, -513, "external merge", "reversedBatches")
    w.query("SELECT k,n FROM range_int8 WHERE k < 3584 ORDER BY n DESC,k",
            rows=[(str(i), str(i)) for i in range(3583, -514, -1)], tag="SELECT 4097")
    w.command("RESET work_mem", "RESET")


def check_snapshot(review, w):
    w.command("CREATE TABLE bounded_keys(k integer PRIMARY KEY, qty integer)", "CREATE TABLE")
    w.command("INSERT INTO bounded_keys SELECT i,i FROM generate_series(1,4096) AS g(i)", "INSERT 0 4096")

    def fetch(lo, hi, keys, *, indexed, ready=b"I"):
        before = scan_counts(w, "bounded_keys") if review.server else None
        sql = f"SELECT k FROM bounded_keys WHERE k >= {lo} AND k < {hi} ORDER BY k"
        w.query(sql, rows=[(str(k),) for k in keys], fields=[("k", 23)],
                tag=f"SELECT {len(keys)}", ready=ready)
        if before is not None:
            delta = tuple(a - b for a, b in zip(scan_counts(w, "bounded_keys"), before))
            if indexed:
                assert delta == (0, 0, 1, len(keys)), (sql, delta)
            else:
                assert delta[0] == 1 and delta[2:] == (0, 0), (sql, delta)

    # The current tree no longer contains 442. An older snapshot must
    # still return it and must not see the peer's new key instead.
    with peer_socket(review) as sock:
        peer = Wire(review.client, sock)
        w.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        w.query("SELECT qty FROM bounded_keys WHERE k=442", rows=[("442",)], ready=b"T")
        peer.command("UPDATE bounded_keys SET k=5002 WHERE k=442", "UPDATE 1")
        fetch(440, 444, [440, 441, 442, 443], indexed=False, ready=b"T")
        fetch(5000, 5004, [], indexed=False, ready=b"T")
        w.command("COMMIT", "COMMIT")
    fetch(440, 444, [440, 441, 443], indexed=True)
    fetch(5000, 5004, [5002], indexed=True)
    w.command("SET work_mem='64kB'", "SET")
    fetch(501, 1301, range(501, 1301), indexed=False)
    w.command("RESET work_mem", "RESET")


def main():
    review = Review("integer_cast_range")
    try:
        w = Wire(review.client, review.sock)
        for args in (("smallint", "int2", 21, "!h"), ("integer", "int4", 23, "!i"),
                     ("bigint", "int8", 20, "!q")):
            check_width(w, review.server is not None, *args)
        check_bigint_edges(w)
        check_forward_payload(w, review.server is not None)
        check_range_sort(w, review.server is not None)
        check_snapshot(review, w)
        if review.server:
            check_range_estimates(w)
        w.command("CREATE ROLE range_reader", "CREATE ROLE")
        w.command("GRANT SELECT(n) ON range_int4 TO range_reader", "GRANT")
        w.command("SET ROLE range_reader", "SET")
        protected = "SELECT n FROM range_int4 WHERE k >= 437 AND k < 447 ORDER BY k"
        w.query(protected, state="42501", tag=None)
        w.command("RESET ROLE", "RESET")
        w.command("GRANT SELECT(k) ON range_int4 TO range_reader", "GRANT")
        w.command("CREATE POLICY narrow ON range_int4 FOR SELECT TO range_reader USING (k=442)", "CREATE POLICY")
        w.command("ALTER TABLE range_int4 ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
        w.command("SET ROLE range_reader", "SET")
        w.query(protected, rows=[("442",)], fields=[("n", 23)])
        w.command("RESET ROLE", "RESET")
        w.command("ALTER TABLE range_int4 DISABLE ROW LEVEL SECURITY", "ALTER TABLE")
        w.command("CREATE SCHEMA range_shadow", "CREATE SCHEMA")
        w.command("CREATE DOMAIN range_shadow.int4 AS integer CHECK (VALUE < 0)", "CREATE DOMAIN")
        w.command("SET search_path=range_shadow,public,pg_catalog", "SET")
        for expr, state in (("1::int4", "23514"), ("'bad'::integer", "22P02"), ("'32768'::smallint", "22003")):
            w.query(f"SELECT n FROM range_int4 WHERE k >= {expr} ORDER BY k LIMIT 2", state=state, tag=None)
        w.command("RESET search_path", "RESET")

        def mutate(sql, tag, ready, fetched):
            before = scan_counts(w, "range_int4") if review.server else None
            w.command(sql, tag, ready)
            if before is not None:
                delta = tuple(a - b for a, b in zip(scan_counts(w, "range_int4"), before))
                assert delta == (0, 0, 1, fetched), (sql, delta)

        mutate("UPDATE range_int4 SET n=n+100 WHERE k IN (4::integer, 6::integer)", "UPDATE 2", b"I", 2)
        w.command("BEGIN", "BEGIN", b"T")
        mutate("DELETE FROM range_int4 WHERE k BETWEEN 4::integer AND 6::integer", "DELETE 3", b"T", 3)
        w.query("SELECT n FROM range_int4 WHERE k IN (4, 5, 6) ORDER BY k", rows=[], tag="SELECT 0", ready=b"T")
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_range_sort(w, review.server is not None, after_restart=True)
        w.query("SELECT n FROM range_int4 WHERE k BETWEEN 4::integer AND 6::integer ORDER BY k LIMIT 3",
                rows=[("104",), ("5",), ("106",)], tag="SELECT 3", fields=[("n", 23)])
        w.query("SELECT n FROM range_int4 WHERE k >= 4 AND k < 7 ORDER BY k",
                rows=[("104",), ("5",), ("106",)], tag="SELECT 3", fields=[("n", 23)])
    finally:
        review.close()


if __name__ == "__main__":
    main()
