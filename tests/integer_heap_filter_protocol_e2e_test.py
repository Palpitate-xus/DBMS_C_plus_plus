#!/usr/bin/env python3
"""Check integer and text filters, ordered disjunctions and rebinds on heap scans."""
import json
import socket
from struct import pack

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


TABLE = "heap_ranges"
QUERY = f"SELECT k FROM {TABLE} WHERE "
EMPTY_RANGES = [
    ("n>1 AND n<2", []),
    ("n>32767", []),
    ("n BETWEEN 2 AND 1", []),
    ("n NOT BETWEEN -2 AND 1 AND n>=-2 AND n<=1", []),
    ("n IS NULL AND n<>1", []),
    ("k IS NULL", []),
    ("n<>1 AND n>=1 AND n<=1", []),
    ("amount<9007199254740993 AND amount>=9007199254740993", []),
    ("label='青木' AND length(label)=3", []),
    ("length(label)<0", []),
    ("n IN (1,3) AND n=2", []),
    ("k IN (1,2,3) AND k>=4", []),
]
CASES = EMPTY_RANGES + [
    ("n>=1 AND n<2", [4]),
    ("n IN (1,2,1) AND n>=2", [5]),
    ("k IN (2,2,5,7,1) AND k>1", [2, 5, 7]),
    ("amount IN (9007199254740993,9223372036854775807)", [5, 6]),
    ("k>4 AND k<7 OR k>=6", [5, 6, 7]),
    ("n IN (1,2,NULL) AND n=1", [4]),
    ("n NOT IN (1,NULL)", []),
    ("n IS NULL OR n>=32767", [6, 7]),
    ("(n IS NULL OR n=1) AND (n IS NULL OR n=2)", [7]),
    ("(n<1 AND n>=1) OR n=2", [5]),
    ("n IS NOT NULL AND k>3 AND n<=2", [4, 5]),
    ("n=-32768 OR n=32767", [1, 6]),
    ("amount>=9007199254740993 AND amount<9223372036854775807", [5]),
    ("amount=-9223372036854775808", [1]),
    ("amount=9223372036854775807", [6]),
    ("n>-1.5 AND n<0", [2]),
    ("label='青木' AND length(label)=2", [1, 4]),
    ("n=k-3", [2, 3, 4, 5]),
    ("label='NULL' OR label IS NULL", [2, 7]),
    ("label='' OR label='青木'", [1, 3, 4]),
    ("label<>'red' AND label IS NOT NULL", [1, 3, 4, 7]),
    ("label='red' AND amount>9007199254740993 OR n=1", [4, 6]),
    ("label='red' OR label='red' OR n>=2", [5, 6]),
    ("label=NULL OR n=0", [3]),
]


def check_queries(w):
    for condition, keys in CASES:
        w.query(QUERY + condition + " ORDER BY k", fields=[("k", 23)],
                rows=[(str(i),) for i in keys], tag=f"SELECT {len(keys)}")
    w.query(f"SELECT label FROM {TABLE} WHERE k>=5 OR k=5 ORDER BY k DESC",
            fields=[("label", 25)], rows=[("NULL",), ("red",), ("red",)], tag="SELECT 3")
    w.query(f"SELECT k AS id FROM {TABLE} WHERE n>=0 OR n IS NULL ORDER BY id DESC LIMIT 3 OFFSET 1",
            fields=[("id", 23)], rows=[("6",), ("5",), ("4",)], tag="SELECT 3")
    w.query(QUERY + "label='red' OR n IS NULL ORDER BY n DESC NULLS LAST",
            fields=[("k", 23)], rows=[("6",), ("5",), ("7",)], tag="SELECT 3")
    w.query(QUERY + "n=0 AND 1/n=1", state="22012", tag=None)
    w.query(QUERY + "n>5 AND n<1 AND missing=1", state="42703", tag=None)


def check_reads(w):
    # The relation is opened and locked even for a proven empty range.
    def read_count():
        rows, state, _, _, _ = runner.decode_wire_result(
            w.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
        assert state is None
        row, = [r for r in rows if r[0] == TABLE]
        return int(row[2])

    for condition, keys, count in [(c, keys, 0) for c, keys in EMPTY_RANGES] + [
            ("k<3 OR k>=6", [1, 2, 6, 7], 7),
            ("label='red' OR n>=2", [5, 6], 7),
            ("n>10 AND n<20", [], 7), ("n>=1 AND n<2", [4], 7)]:
        sql = QUERY + condition + " ORDER BY k"
        before = read_count()
        frames = w.send_statements(sql)
        rows = [(str(i),) for i in keys]
        w.check(sql, frames, fields=[("k", 23)], rows=rows, tag=f"SELECT {len(rows)}")
        assert read_count() - before == count, sql
        plan = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) " + sql
        frames = w.send_statements(plan)
        text, = [row[0].decode() for row in w.client.data_row_values(frames)]
        w.check(plan, frames, fields=[("QUERY PLAN", 114)], rows=[(text,)], tag="EXPLAIN")
        root = json.loads(text)["plan"]
        assert root["actualRows"] == len(rows), (sql, root)
        nodes, scans = [root], []
        while nodes:
            node = nodes.pop()
            nodes.extend(node.get("children", []))
            if node["nodeType"] == "TableScan":
                scans.append(node.get("actualRows", 0))
        assert scans == [count], (sql, root)


def check_lock(review, w):
    with socket.create_connection(("127.0.0.1", review.server["port"]), timeout=15) as sock:
        review.client.startup(sock, "alice", "info")
        other = Wire(review.client, sock)
        other.command("SET lock_timeout = 100", "SET")
        w.command("BEGIN", "BEGIN", b"T")
        w.query(QUERY + "n>1 AND n<2", rows=[], tag="SELECT 0", ready=b"T")
        ddl = f"ALTER TABLE {TABLE} ADD COLUMN extra integer"
        other.query(ddl, state="55P03", tag=None)
        w.command("COMMIT", "COMMIT")
        other.command(ddl, "ALTER TABLE")


def check_rebind(w):
    sql = QUERY + "amount >= $1 AND amount < $2 ORDER BY k"
    name = b"bound_range"
    assert w.exchange(w.parse(sql, name, (20, 20)) + w.packet(b"S")) == [
        (b"1", b""), (b"Z", b"I")]
    for binary in (False, True):
        for lo, hi, keys in [(0, 1, [3]), (1, 1, []), (3, -1, []),
                             (None, 0, []), (2**53, 2**53+2, [4, 5]), (0, 1, [3])]:
            args = [None if x is None else pack("!q", x) if binary else str(x).encode()
                    for x in (lo, hi)]
            frames = w.exchange(w.bind(name, args, input_formats=(int(binary),)) +
                                w.describe_portal() + w.execute() + w.packet(b"S"))
            w.check((lo, hi), frames, fields=[("k", 23)], rows=[(str(i),) for i in keys],
                    tag=f"SELECT {len(keys)}")
    assert w.exchange(w.packet(b"C", b"S" + name + b"\0") + w.packet(b"S")) == [
        (b"3", b""), (b"Z", b"I")]


def check_text_rebind(w):
    sql = QUERY + "label=$1 OR k=$2 ORDER BY k"
    name = b"text_or_key"
    assert w.exchange(w.parse(sql, name, (25, 23)) + w.packet(b"S")) == [
        (b"1", b""), (b"Z", b"I")]
    for binary in (False, True):
        for value, key, expected in [(b"NULL", 2, [2, 7]), (None, 3, [3]), (b"", 3, [3]),
                                     (b"red", 6, [5, 6]), (None, None, []),
                                     ("青木".encode(), None, [1, 4]), (b"NULL", 1, [1, 7])]:
            number = None if key is None else pack("!i", key) if binary else str(key).encode()
            frames = w.exchange(w.bind(name, [value, number], input_formats=(int(binary),)) +
                                w.describe_portal() + w.execute() + w.packet(b"S"))
            w.check((value, key), frames, fields=[("k", 23)], rows=[(str(i),) for i in expected],
                    tag=f"SELECT {len(expected)}")
    assert w.exchange(w.packet(b"C", b"S" + name + b"\0") + w.packet(b"S")) == [
        (b"3", b""), (b"Z", b"I")]


def check_order_position(review):
    w = Wire(review.client, review.sock)
    w.command("CREATE TABLE heap_position(id int PRIMARY KEY, label text, n int)", "CREATE TABLE")
    w.command("INSERT INTO heap_position VALUES (1,NULL,0),(2,'blue',NULL),"
              "(3,'青',1),(4,'青',-1),(5,'NULL',-2)", "INSERT 0 5")
    for indexed in (False, True):
        if indexed:
            w.command("CREATE INDEX by_label ON heap_position(label)", "CREATE INDEX")
        for extended in (False, True):
            # Sorting by output position must keep the signed type across OR branches.
            Wire(review.client, review.sock, extended).query(
                "SELECT id,n FROM heap_position WHERE label='青' OR label='NULL' OR label IS NULL "
                "ORDER BY 2 ASC NULLS FIRST", fields=[("id", 23), ("n", 23)],
                rows=[("5", "-2"), ("4", "-1"), ("1", "0"), ("3", "1")], tag="SELECT 4")
    w.command("DROP TABLE heap_position", "DROP TABLE")


def check_text(review):
    w = Wire(review.client, review.sock)
    long_value = "雪" * 3000
    w.command('CREATE TABLE heap_words(k int, a text, b varchar COLLATE "C")', "CREATE TABLE")
    w.command("INSERT INTO heap_words VALUES "
              "(1,NULL,'NULL'),(2,'NULL',NULL),(3,'',''),(4,'O''Brien','a b'),"
              f"(5,'a b','{long_value}'),(6,'{long_value}','O''Brien'),"
              "(7,'red ','red'),(8,'red','red '),(9,'red','red'),(9,'red','red')", "INSERT 0 10")
    for ext in (False, True):
        wire = Wire(review.client, review.sock, ext)
        for clause, keys in [
                ("a='NULL' OR b='NULL'", [1, 2]),
                ("b IS NULL OR b=''", [2, 3]),
                ("a='O''Brien' OR b='O''Brien'", [4, 6]),
                ("b='a b' AND a!='a b'", [4]),
                (f"b='{long_value}' OR a='{long_value}'", [5, 6]),
                ("a='red' OR b='red'", [7, 8, 9, 9]),
                ("a='red' AND b='red '", [8])]:
            wire.query("SELECT k FROM heap_words WHERE " + clause + " ORDER BY k",
                       fields=[("k", 23)], rows=[(str(i),) for i in keys], tag=f"SELECT {len(keys)}")
    w.command("DROP TABLE heap_words", "DROP TABLE")


def main():
    review = Review("heap_ranges")
    try:
        check_order_position(review)
        check_text(review)
        w = Wire(review.client, review.sock)
        w.command(f"CREATE TABLE {TABLE}(k integer NOT NULL,label text,n smallint,amount bigint)",
                  "CREATE TABLE")
        w.command(f"INSERT INTO {TABLE} VALUES (1,'青木',-32768,-9223372036854775808),"
                  "(2,NULL,-1,-1),(3,'',0,0),(4,'青木',1,9007199254740992),"
                  "(5,'red',2,9007199254740993),(6,'red',32767,9223372036854775807),"
                  "(7,'NULL',NULL,NULL)", "INSERT 0 7")
        for extended in (False, True):
            check_queries(Wire(review.client, review.sock, extended))
        check_rebind(w)
        check_text_rebind(w)
        w.command("BEGIN", "BEGIN", b"T")
        w.command(f"UPDATE {TABLE} SET n=15 WHERE k=4", "UPDATE 1", b"T")
        w.query(QUERY + "n>10 AND n<20", rows=[("4",)], ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
            check_reads(w)
            check_lock(review, w)
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_queries(w)
        check_rebind(w)
        check_text_rebind(w)
        w.command(f"DROP TABLE {TABLE}", "DROP TABLE")
        print("INTEGER_HEAP_FILTER_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
