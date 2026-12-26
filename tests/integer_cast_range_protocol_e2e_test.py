#!/usr/bin/env python3
"""Check integer range scans and IN lists against actual visits and PostgreSQL."""
import json
import random
import struct

from compat.numeric_type_review import Review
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
    w.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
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


def main():
    review = Review("integer_cast_range")
    try:
        w = Wire(review.client, review.sock)
        for args in (("smallint", "int2", 21, "!h"), ("integer", "int4", 23, "!i"),
                     ("bigint", "int8", 20, "!q")):
            check_width(w, review.server is not None, *args)
        check_bigint_edges(w)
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
        w.query("SELECT n FROM range_int4 WHERE k BETWEEN 4::integer AND 6::integer ORDER BY k LIMIT 3",
                rows=[("104",), ("5",), ("106",)], tag="SELECT 3", fields=[("n", 23)])
    finally:
        review.close()


if __name__ == "__main__":
    main()
