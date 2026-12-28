#!/usr/bin/env python3
"""Check PostgreSQL 18.6 built-in cast identities, protocol metadata and recovery."""
import hashlib
import json
from pathlib import Path
import subprocess
from struct import pack

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


QUERY = "SELECT * FROM pg_catalog.pg_cast ORDER BY oid"
COLUMNS = ["oid", "castsource", "casttarget", "castfunc", "castcontext", "castmethod"]
# A clean PostgreSQL 18.6 cluster, rows ordered by oid and joined with LF.
DIGEST = "887b9adf616487c7e3713a21f4b9f6b3253cb11a947e3176f3295e51f14c08a4"


def description(fmt):
    return [(name.encode(), 2605, i, 26 if i <= 4 else 18, 4 if i <= 4 else 1, -1, fmt)
            for i, name in enumerate(COLUMNS, 1)]


def snapshot(w):
    frames = w.send_statements(QUERY)
    assert w.client.row_description_fields(frames) == description(0), frames[:1]
    rows = w.client.data_row_values(frames)
    assert len(rows) == 235 and len({tuple(r[1:3]) for r in rows}) == 235
    assert hashlib.sha256(b"\n".join(b"|".join(row) for row in rows)).hexdigest() == DIGEST
    assert frames[-2:] == [(b"C", b"SELECT 235\0"), (b"Z", b"I")]
    return rows


def binary_portal(w, rows):
    w.command("BEGIN", "BEGIN", b"T")
    bind = b"casts\0list\0" + pack("!HHHH", 0, 0, 1, 1)
    frames = w.exchange(w.parse(QUERY, b"list") + w.packet(b"D", b"Slist\0") +
                        w.packet(b"B", bind) + w.packet(b"D", b"Pcasts\0") + w.packet(b"S"))
    assert [k for k, _ in frames] == [b"1", b"t", b"T", b"2", b"T", b"Z"], frames
    for i, fmt in ((2, 0), (4, 1)):
        assert w.client.row_description_fields([frames[i]]) == description(fmt)
    for start, n in ((0, 1), (1, 102), (103, 0)):
        frames = w.exchange(w.packet(b"E", b"casts\0" + pack("!I", n)) + w.packet(b"S"))
        expected = [[pack("!I", int(x)) for x in r[:4]] + r[4:]
                    for r in rows[start:start+n if n else None]]
        assert w.client.data_row_values(frames) == expected, (start, frames[:1])
        tag = (b"s", b"") if n else (b"C", b"SELECT 132\0")
        assert frames[-2:] == [tag, (b"Z", b"T")], frames[-2:]
    w.command("COMMIT", "COMMIT")
    assert w.exchange(w.packet(b"C", b"Slist\0") + w.packet(b"S")) == [(b"3", b""), (b"Z", b"I")]


def lookups(w, rows):
    w.query("SELECT oid,relname,relnatts,relkind,relam FROM pg_catalog.pg_class WHERE oid=2605",
            rows=[("2605", "pg_cast", "6", "r", "2")])
    w.query("SELECT attname,attnum,atttypid,attlen FROM pg_catalog.pg_attribute "
            "WHERE attrelid=2605 AND attnum>0 ORDER BY attnum",
            rows=[(n.decode(), str(i), str(t), str(length)) for n, _, i, t, length, _, _ in description(0)],
            tag="SELECT 6")
    for i, value in [(0, 9999), (0, 10000), (0, 10234), (0, 10235), (1, 23), (2, 25), (3, 0), (3, 481)]:
        expected = [[x.decode() for x in row] for row in rows if int(row[i]) == value]
        for cond in (f"{COLUMNS[i]}={value}", f"{value}={COLUMNS[i]}"):
            w.query(f"SELECT * FROM pg_cast WHERE {cond} ORDER BY oid",
                    rows=expected, tag=f"SELECT {len(expected)}")
    w.query("SELECT castcontext,castmethod FROM pg_cast WHERE castsource=23 AND casttarget=16",
            rows=[("e", "f")], fields=[("castcontext", 18), ("castmethod", 18)])
    w.query("SELECT castfunc FROM pg_cast WHERE castsource=23 AND casttarget=26",
            rows=[("0",)], fields=[("castfunc", 26)])
    w.query("SELECT oid FROM pg_cast WHERE oid=10000 OR oid=10234 ORDER BY oid",
            rows=[("10000",), ("10234",)], tag="SELECT 2")
    w.query("SELECT s.typname,t.typname,c.castcontext FROM pg_cast c "
            "JOIN pg_type s ON s.oid=c.castsource JOIN pg_type t ON t.oid=c.casttarget "
            "WHERE c.oid=10010", rows=[("int4", "int8", "i")])
    w.query("SELECT castsource::regtype,casttarget::regtype FROM pg_catalog.pg_cast WHERE oid=10010",
            rows=[("integer", "bigint")], fields=[("castsource", 2206), ("casttarget", 2206)])
    w.query("SELECT oid FROM pg_cast WHERE castsource='int4'::regtype AND casttarget='int8'::regtype",
            rows=[("10010",)], fields=[("oid", 26)])
    w.query("SELECT 'pg_cast'::regclass::oid", rows=[("2605",)])
    w.query("SELECT missing FROM pg_cast LIMIT 0", state="42703", tag=None)


def check_plans(w, reference):
    def plan(select, analyze):
        options = "ANALYZE, TIMING OFF, " if analyze else ""
        sql = f"EXPLAIN ({options}COSTS OFF, FORMAT JSON) {select}"
        frames = w.send_statements(sql)
        values = w.client.data_row_values(frames)
        assert len(values) == 1 and len(values[0]) == 1, (sql, frames)
        text = values[0][0].decode()
        w.check(sql, frames, rows=[(text,)], fields=[("QUERY PLAN", 114)], tag="EXPLAIN")
        doc = json.loads(text)
        root = doc[0]["Plan"] if reference else doc["plan"]
        pending, scans = [root], []
        while pending:
            node = pending.pop()
            pending.extend(node.get("Plans" if reference else "children", []))
            if node.get("Relation Name" if reference else "relation") == "pg_cast":
                scans.append(node)
        assert len(scans) == 1, root
        if not reference:
            assert scans[0]["nodeType"] == "Catalog Scan", scans
        actual = "Actual Rows" if reference else "actualRows"
        assert (actual in root) == analyze and (actual in scans[0]) == analyze, root
        return root.get(actual), scans[0].get(actual)

    select = "SELECT 300/(castsource::integer-23) FROM pg_catalog.pg_cast WHERE oid=10010"
    assert plan(select, False) == (None, None)
    w.query(f"EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF) {select}", state="22012", tag=None)
    for predicate, expected, scanned in [
            ("oid=10010", 1, 1), ("oid=9999", 0, 0), ("castfunc=0", 69, 69),
            ("castsource=23 AND casttarget=20", 1, 22),
            ("castsource=23 OR casttarget=20", 41, 235),
            ("castmethod='b' AND castsource=23", 12, 235)]:
        sql = f"SELECT * FROM pg_cast WHERE {predicate} ORDER BY oid"
        output, source = plan(sql, True)
        assert output == expected, (sql, output)
        if not reference:
            assert source == scanned, (sql, source)
    grouped = ("SELECT castmethod,castcontext,count(*) FROM pg_catalog.pg_cast "
               "GROUP BY castmethod,castcontext ORDER BY castmethod,castcontext")
    assert plan(grouped, False) == (None, None)
    output, source = plan(grouped, True)
    assert output == 7 and (reference or source == 235), (output, source)
    via_view = "SELECT oid,count(*) FROM public.cast_view GROUP BY oid ORDER BY oid"
    assert plan(via_view, False) == (None, None)
    assert plan(via_view, True)[0] == 1
    sql = "EXPLAIN (COSTS OFF) SELECT * FROM pg_catalog.pg_cast WHERE oid=10010"
    frames = w.send_statements(sql)
    rows = [(v.decode(),) for v, in w.client.data_row_values(frames)]
    w.check(sql, frames, rows=rows, fields=[("QUERY PLAN", 25)], tag="EXPLAIN")
    assert any("pg_cast" in row and "Scan" in row for row, in rows), rows


def check_catalog_version(review, rows):
    # The runner owns this private cluster. Edit only its offline version marker.
    server = review.server
    directory = Path(server["dir"])
    marker = directory / "info" / "pg_catalog" / ".cast_catalog_version"
    version = marker.read_bytes()
    assert version == b"DBMS_CAST_CATALOG1\n"
    process = server["process"]
    review.sock.close()
    process.kill()
    assert process.wait(timeout=10) < 0
    try:
        for damaged in (version[:-1], version.replace(b"1", b"2")):
            marker.write_bytes(damaged)
            start = subprocess.run(process.args, cwd=directory, timeout=30,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            assert start.returncode == 1 and b"XX001" in start.stdout, start
            assert marker.name.encode() in start.stdout and marker.read_bytes() == damaged
    finally:
        marker.write_bytes(version)
    review.runner.launch_ours(server, review.client)
    review.sock = server["sock"]
    w = Wire(review.client, review.sock)
    assert snapshot(w) == rows
    w.query("SELECT marker FROM public.pg_cast", rows=[("20",)])
    return w


def main():
    review = Review("casts")
    try:
        w = Wire(review.client, review.sock)
        rows = snapshot(w)
        binary_portal(w, rows)
        w.command("CREATE VIEW public.cast_view AS SELECT oid FROM pg_catalog.pg_cast WHERE oid=10010",
                  "CREATE VIEW")
        copy = w.send_statements("COPY (SELECT * FROM pg_catalog.pg_cast WHERE oid=10010) TO STDOUT")
        assert copy == [(b"H", pack("!BH", 0, 6) + bytes(12)), (b"d", b"10010\t23\t20\t481\ti\tf\n"),
                        (b"c", b""), (b"C", b"COPY 1\0"), (b"Z", b"I")], copy
        for extended in (False, True):
            wire = Wire(review.client, review.sock, extended)
            lookups(wire, rows)
            check_plans(wire, review.server is None)
        w.command("CREATE ROLE cast_reader", "CREATE ROLE")
        w.command("SET ROLE cast_reader", "SET")
        w.query("SELECT count(*) FROM pg_catalog.pg_cast", rows=[("235",)])
        w.command("RESET ROLE", "RESET")
        w.command("DROP ROLE cast_reader", "DROP ROLE")
        sql = "SELECT casttarget FROM pg_cast WHERE oid=$1"
        statement = b"by_oid"
        assert w.exchange(w.parse(sql, statement, (26,)) + w.packet(b"S")) == [
            (b"1", b""), (b"Z", b"I")]
        for oid, result in [(10010, "20"), (10011, "21"), (9999, None), (10010, "20")]:
            frames = w.exchange(w.bind(statement, (pack("!I", oid),), input_formats=(1,)) +
                                w.describe_portal() + w.execute() + w.packet(b"S"))
            values = [] if result is None else [(result,)]
            w.check(sql, frames, rows=values, fields=[("casttarget", 26)], tag=f"SELECT {len(values)}")
        assert w.exchange(w.packet(b"C", b"Sby_oid\0") + w.packet(b"S")) == [
            (b"3", b""), (b"Z", b"I")]
        w.command("CREATE TABLE public.pg_cast(marker integer)", "CREATE TABLE")
        w.command("INSERT INTO public.pg_cast SELECT casttarget::integer FROM pg_catalog.pg_cast "
                  "WHERE oid=10010", "INSERT 0 1")
        w.query("SELECT casttarget FROM pg_cast WHERE oid=10010", rows=[("20",)])
        w.command("SET search_path=public,pg_catalog", "SET")
        w.query("SELECT * FROM pg_cast", rows=[("20",)], fields=[("marker", 23)])
        copy = w.send_statements("COPY pg_cast TO STDOUT")
        assert [data for kind, data in copy if kind == b"d"] == [b"20\n"], copy
        w.command("UPDATE pg_cast SET marker=21", "UPDATE 1")
        w.query("SELECT marker FROM public.pg_cast", rows=[("21",)])
        w.command("UPDATE public.pg_cast SET marker=20", "UPDATE 1")
        assert snapshot(w) == rows
        w.command("RESET search_path", "RESET")
        w.command("BEGIN", "BEGIN", b"T")
        w.command("DELETE FROM public.pg_cast", "DELETE 1", b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
            for extended in (False, True):
                writer = Wire(review.client, review.sock, extended)
                for target in ("pg_cast", "pg_catalog.pg_cast"):
                    for sql in (f"DELETE FROM {target}", f"UPDATE {target} SET castsource=1",
                                f"UPDATE {target} SET marker=9", f"TRUNCATE {target}",
                                f"INSERT INTO {target} SELECT * FROM pg_catalog.pg_cast"):
                        writer.query(sql, state="0A000", tag=None)
            for direction in ("TO STDOUT", "FROM STDIN"):
                w.query(f"COPY pg_cast {direction}", state="0A000", tag=None)
        else:
            w.command("ROLLBACK", "ROLLBACK")
        w.query("SELECT * FROM public.pg_cast", rows=[("20",)])
        assert snapshot(w) == rows
        if review.server:
            w = check_catalog_version(review, rows)
        check_plans(w, review.server is None)
        w.command("DROP VIEW public.cast_view", "DROP VIEW")
        w.command("DROP TABLE public.pg_cast", "DROP TABLE")
        print("PG_CAST_CATALOG_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
