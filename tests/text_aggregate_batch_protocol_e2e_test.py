#!/usr/bin/env python3
"""Cross-page text reductions with per-aggregate filters and crash recovery."""
import re
from pathlib import Path
from struct import pack

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


TABLE = "text_batch_rows"
SIZE = 1024
NOTES = {0: None, 63: "", 128: "NULL", 255: "__TOAST__42", 511: "é汉🙂" * 2000, 900: "a "}
OTHER = {0: "首", 63: None, 255: "__TOAST__777", 511: "松" * 3100, 512: ""}
QUERY = f"""SELECT count(*) AS n, sum(length(note)) AS chars, sum(octet_length(note)) AS bytes,
    max(char_length(note)) AS longest, sum(length(other)) FILTER (WHERE length(note)>2) AS extra,
    sum(id) FILTER (WHERE other='__TOAST__777') AS marker,
    count(note) FILTER (WHERE other IS NULL) AS missing FROM {TABLE}"""
FIELDS = [("n", 20), ("chars", 20), ("bytes", 20), ("longest", 23),
          ("extra", 20), ("marker", 20), ("missing", 20)]


def note(i):
    return NOTES.get(i, "青木")


def other(i):
    return OTHER.get(i, "é")


def expected(ids):
    present = [note(i) for i in ids if note(i) is not None]
    extra = [len(other(i)) for i in ids if len(note(i) or "") > 2 and other(i) is not None]
    markers = [i for i in ids if other(i) == "__TOAST__777"]
    return (str(len(ids)), str(sum(map(len, present))) if present else None,
            str(sum(len(s.encode()) for s in present)) if present else None,
            str(max(map(len, present))) if present else None,
            str(sum(extra)) if extra else None, str(sum(markers)) if markers else None,
            str(sum(note(i) is not None and other(i) is None for i in ids)))


def populate(w):
    def literal(value):
        return "NULL" if value is None else "'" + value + "'"

    w.command(f"CREATE TABLE {TABLE}(id integer, note text, other varchar, unused text)", "CREATE TABLE")
    for start in range(0, SIZE, 128):
        values = []
        for i in range(start, start + 128):
            unused = "repeat('unused',2000)" if i % 128 == 0 else "NULL"
            values.append(f"({i},{literal(note(i))},{literal(other(i))},{unused})")
        w.command(f"INSERT INTO {TABLE} VALUES " + ",".join(values), "INSERT 0 128")


def check_values(w):
    for condition, ids in [
            ("", range(SIZE)), (" WHERE id<0", []), (" WHERE note IS NULL", [0]),
            (" WHERE note=''", [63]), (" WHERE note='NULL'", [128]),
            (" WHERE note='__TOAST__42'", [255]), (" WHERE length(note)>5000", [511]),
            (" WHERE length(note)=2 AND note<>'青木'", [900]),
            (" WHERE id IN (0,63,128,255,511,900)", list(NOTES))]:
        w.query(QUERY + condition, fields=FIELDS, rows=[expected(ids)], tag="SELECT 1")


def check_average(w, *, check_stats):
    def scan_counts():
        rows, state, *_ = runner.decode_wire_result(w.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
        assert state is None
        row, = [r for r in rows if r[0] == TABLE]
        return int(row[1]), int(row[2])

    # EXPLAIN alone can report a batched scan while ordinary execution
    # skips the scan counters. Measure the SELECT itself in both protocols.
    if check_stats:
        scans, visited = scan_counts()
    w.query(f"SELECT avg(length(note)) AS mean FROM {TABLE}",
            fields=[("mean", 1700)], rows=[("7.8719452590420332",)], tag="SELECT 1")
    if check_stats:
        assert scan_counts() == (scans + 1, visited + SIZE)


def check_bind(w):
    name = b"measure_text"
    sql = QUERY + " WHERE id>=$1"
    assert w.exchange(w.parse(sql, name, (23,)) + w.packet(b"S")) == [(b"1", b""), (b"Z", b"I")]
    for fmt in (0, 1):
        for lower in (511, SIZE, None, 0):
            arg = None if lower is None else pack("!i", lower) if fmt else str(lower).encode()
            ids = [] if lower is None else range(lower, SIZE)
            frames = w.exchange(w.bind(name, [arg], input_formats=(fmt,)) + w.describe_portal()
                                + w.execute() + w.packet(b"S"))
            w.check(sql, frames, fields=FIELDS, rows=[expected(ids)], tag="SELECT 1")


def check_plan(w):
    for node, sql in [
            ("StoredTextLengthAggregate", QUERY + " WHERE length(note)>0"),
            ("StoredIntegerAggregate", f"SELECT sum(id) FROM {TABLE} WHERE note='青木'"),
            ("StoredCount", f"SELECT count(*) FILTER (WHERE note='NULL') FROM {TABLE}")]:
        frames = w.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
        rows, code, _, _, tag = runner.decode_wire_result(frames)
        assert code is None and tag == "EXPLAIN", frames
        plan = [line for line, in rows]
        assert any(node in line and "batchMode=textFields" in line for line in plan), plan
        assert any(int(pages) > 1 for pages in re.findall(r"heapBatches=(\d+)", " ".join(plan))), plan
        assert any("TableScan" in line and f"actual rows={SIZE} " in line for line in plan), plan


def check_single_integer(w):
    w.command("CREATE TABLE batch_values (id integer, n smallint, v integer, b bigint)", "CREATE TABLE")
    w.command("""INSERT INTO batch_values VALUES
        (1,-32768,-2147483648,-9223372036854775808),
        (2,32767,2147483647,9223372036854775807),
        (3,NULL,NULL,NULL),(4,-1,-1,9007199254740993),(NULL,0,0,1)""", "INSERT 0 5")
    for expr, condition, expected_value, oid in [
            ("sum(n)", "id>=1", "-2", 20),
            ("sum(v)", "id IN (1,2,3)", "-1", 20),
            ("sum(b)", "id<>1", "9232379236109516800", 1700),
            ("min(n)", "id NOT BETWEEN 2 AND 4", "-32768", 21),
            ("max(v)", "id>0 AND id<=2", "2147483647", 23),
            ("min(b)", "id<=2", "-9223372036854775808", 20),
            ("avg(n)", "id=3", None, 1700),
            ("sum(n)", "id IS NULL", "0", 20),
            ("sum(b)", "id>4", None, 1700),
            ("sum(v) FILTER (WHERE id>1)", "id<=4", "2147483646", 20)]:
        sql = f"SELECT {expr} AS result FROM batch_values WHERE {condition}"
        w.query(sql, fields=[("result", oid)], rows=[(expected_value,)], tag="SELECT 1")
    w.command("DROP TABLE batch_values", "DROP TABLE")


def check_long_pages(w):
    w.command("CREATE TABLE long_values (id integer, payload text)", "CREATE TABLE")
    for start in range(0, 512, 64):
        rows = [f"({i},repeat('汉🙂',{1200+i}))" for i in range(start, start + 64)]
        w.command("INSERT INTO long_values VALUES " + ",".join(rows), "INSERT 0 64")
    for clause, ids in [("", range(512)), (" WHERE id>=256", range(256, 512))]:
        total = sum(1200 + i for i in ids)
        sql = "SELECT sum(octet_length(payload)) AS bytes, sum(length(payload)) AS chars FROM long_values"
        w.query(sql + clause, fields=[("bytes", 20), ("chars", 20)],
                rows=[(str(7 * total), str(2 * total))], tag="SELECT 1")
    w.command("DROP TABLE long_values", "DROP TABLE")


def check_missing_storage(review):
    # Only touch the isolated server's test relation. Warm both owners, then
    # require a fresh check on the next scan, even on the same connection.
    sql = f"SELECT sum(octet_length(note)) AS bytes FROM {TABLE}"
    w = Wire(review.client, review.sock)
    for suffix in ("idx", "dt"):
        w.query(sql + " WHERE id=511", fields=[("bytes", 20)], rows=[("18000",)], tag="SELECT 1")
        path, = Path(review.server["dir"]).rglob(f"{TABLE}.toast.{suffix}")
        held = path.with_suffix(".held")
        assert path.is_file() and not path.is_symlink() and not held.exists()
        path.rename(held)
        try:
            for extended in (False, True):
                wire = Wire(review.client, review.sock, extended)
                wire.query(sql + " WHERE id=1", fields=[("bytes", 20)], rows=[("6",)], tag="SELECT 1")
                # Computing an integer aggregate must not expand an unused text column.
                wire.query(f"SELECT max(id) AS high FROM {TABLE} WHERE id>=1",
                           fields=[("high", 23)], rows=[(str(SIZE - 1),)], tag="SELECT 1")
                for query in [sql, f"SELECT count(*) FROM {TABLE} WHERE length(note)>1",
                              f"SELECT sum(id) FILTER (WHERE note='') FROM {TABLE}"]:
                    frames = wire.send_statements(query)
                    _, state, message, _, _ = runner.decode_wire_result(frames)
                    assert state == "58030" and "TOAST" in message, (query, state, message)
                    assert frames[-1] == (b"Z", b"I"), frames
        finally:
            held.rename(path)
        w.query(sql + " WHERE id=511", fields=[("bytes", 20)], rows=[("18000",)], tag="SELECT 1")


def main():
    review = Review("text_aggregate_batch")
    try:
        w = Wire(review.client, review.sock)
        populate(w)
        for extended in (False, True):
            wire = Wire(review.client, review.sock, extended)
            check_values(wire)
            check_average(wire, check_stats=bool(review.server))
        check_bind(w)
        for extended in (False, True):
            check_single_integer(Wire(review.client, review.sock, extended))
        check_long_pages(w)
        w.command("BEGIN", "BEGIN", b"T")
        w.command(f"UPDATE {TABLE} SET note=NULL WHERE id=511", "UPDATE 1", b"T")
        w.query(QUERY + " WHERE length(note)>5000", fields=FIELDS, rows=[expected([])], ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_values(w)
        if review.server:
            check_plan(w)
            check_missing_storage(review)
        w.command(f"DROP TABLE {TABLE}", "DROP TABLE")
        print("TEXT_AGGREGATE_BATCH_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
