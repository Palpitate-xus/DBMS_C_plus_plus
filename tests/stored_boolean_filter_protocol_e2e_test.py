#!/usr/bin/env python3
"""Check AND/OR filters before sorting and aggregation, including reopened scans."""
from struct import pack

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


TABLE = "filter_branches"
SELECT = f"SELECT k FROM {TABLE} WHERE "
ORDER = " ORDER BY qty,k"
CASES = [
    ("label='青木' AND k>=2 OR k=6", [2, 6]),
    ("k=1 OR qty=1", [3, 5, 1]),
    ("(label='青木' OR k=3) AND (qty=1 OR amount>9007199254740992)", [3, 2]),
    ("(label IS NULL OR k=3) AND (qty IS NOT NULL OR k=5)", [3, 5]),
    ("label='青木' AND length(label)=3 OR k>5 AND k<6", []),
    ("length(label)=1 OR label='NULL'", [3, 0]),
    ("label='abc' OR label='青木'", [1, 2, 6]),
    ("qty=2 OR label='青木' OR amount=9007199254740993", [1, 2, 6]),
    ("(k>5 AND k<6) OR (qty=1 AND label IS NULL)", [5]),
    ("qty IS NULL OR (label='' AND amount<0)", [4, 0]),
]


def check_results(w):
    for condition, keys in CASES:
        w.query(SELECT + condition + ORDER, fields=[("k", 23)],
                rows=[(str(k),) for k in keys], tag=f"SELECT {len(keys)}")
        w.query(f"SELECT count(*),sum(k) FROM {TABLE} WHERE " + condition,
                fields=[("count", 20), ("sum", 20)],
                rows=[(str(len(keys)), str(sum(keys)) if keys else None)], tag="SELECT 1")
    w.query(SELECT + "NOT (label='青木' OR qty=1)" + ORDER,
            fields=[("k", 23)], rows=[("4",), ("6",)], tag="SELECT 2")
    w.query(SELECT + "label=NULL OR k=5" + ORDER,
            fields=[("k", 23)], rows=[("5",)], tag="SELECT 1")
    w.query(SELECT + "k=6 OR 1/k>0" + ORDER, tag=None, state="22012")


def check_rebind(w):
    name = b"branch_params"
    sql = SELECT + "(label=$1 OR k=3) AND (amount>=$2 OR qty=1)" + ORDER
    assert w.exchange(w.parse(sql, name, (25, 20)) + w.packet(b"S")) == [
        (b"1", b""), (b"Z", b"I")]
    for binary in (False, True):
        for label, limit, keys in [("青木", 2**53+1, [3, 2]), (None, 0, [3]),
                                   ("abc", 2**53+1, [3]), ("abc", 2**53, [3, 6]),
                                   ("", -40, [4, 3]), ("青木", None, [3])]:
            args = [None if label is None else label.encode(),
                    None if limit is None else pack("!q", limit) if binary else str(limit).encode()]
            frames = w.exchange(w.bind(name, args, input_formats=(int(binary),)) +
                                w.describe_portal() + w.execute() + w.packet(b"S"))
            w.check((label, limit), frames, fields=[("k", 23)], rows=[(str(k),) for k in keys],
                    tag=f"SELECT {len(keys)}")
    assert w.exchange(w.packet(b"C", b"S" + name + b"\0") + w.packet(b"S")) == [
        (b"3", b""), (b"Z", b"I")]


def check_plan(w):
    def read_count():
        rows, state, _, _, _ = runner.decode_wire_result(
            w.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
        assert state is None
        row, = [r for r in rows if r[0] == TABLE]
        return int(row[2])

    for condition, keys in CASES:
        sql = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + SELECT + condition + ORDER
        before = read_count()
        rows, code, _, _, tag = runner.decode_wire_result(w.send_statements(sql))
        assert read_count() - before == (7 if keys else 0), condition
        assert (code, tag) == (None, "EXPLAIN")
        plan = [line for line, in rows]
        assert any("StoredFilter" in line and f"actual rows={len(keys)} " in line
                   for line in plan), (condition, plan)
        if keys:
            assert any("TableScan" in line and "actual rows=7 " in line for line in plan), plan
            assert any(f"storedWhereRows={len(keys)}" in line for line in plan), plan
        else:
            assert not any("TableScan" in line and "actual rows=7 " in line for line in plan), plan


def check_policy(w):
    w.command("CREATE ROLE branch_reader", "CREATE ROLE")
    w.command(f"GRANT SELECT ON {TABLE} TO branch_reader", "GRANT")
    w.command(f"CREATE POLICY hide_tail ON {TABLE} FOR SELECT TO branch_reader USING (k<4)",
              "CREATE POLICY")
    w.command(f"ALTER TABLE {TABLE} ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    w.command("SET ROLE branch_reader", "SET")
    w.query(SELECT + CASES[0][0] + ORDER, fields=[("k", 23)], rows=[("2",)], tag="SELECT 1")
    w.query(f"SELECT count(*),sum(k) FROM {TABLE} WHERE " + CASES[0][0],
            fields=[("count", 20), ("sum", 20)], rows=[("1", "2")], tag="SELECT 1")
    w.command("RESET ROLE", "RESET")


def check_long_text(review):
    w = Wire(review.client, review.sock)
    value = "雪" * 3000
    w.command("CREATE TABLE branch_notes(k integer, message text)", "CREATE TABLE")
    w.command(f"INSERT INTO branch_notes VALUES (1,'{value}'),(2,NULL),(3,''),(4,'NULL')",
              "INSERT 0 4")
    for extended in (False, True):
        wire = Wire(review.client, review.sock, extended)
        for cond, keys in [(f"message='{value}' OR k=3", [1, 3]),
                           ("length(message)=3000 OR message IS NULL", [1, 2]),
                           ("message='NULL' OR message IS NULL", [2, 4])]:
            wire.query("SELECT k FROM branch_notes WHERE " + cond + " ORDER BY k,message",
                       fields=[("k", 23)], rows=[(str(k),) for k in keys], tag=f"SELECT {len(keys)}")
    w.command("DROP TABLE branch_notes", "DROP TABLE")


def main():
    review = Review("filter_branches")
    try:
        check_long_text(review)
        w = Wire(review.client, review.sock)
        w.command(f"CREATE TABLE {TABLE}(k integer, label text, qty smallint, amount bigint)",
                  "CREATE TABLE")
        w.command(f"INSERT INTO {TABLE} VALUES (0,'NULL',NULL,0),(1,'青木',2,NULL),"
                  "(2,'青木',2,9007199254740993),(3,'雪',1,0),(4,'',0,-40),"
                  "(5,NULL,1,-2),(6,'abc',2,9007199254740992)", "INSERT 0 7")
        for extended in (False, True):
            check_results(Wire(review.client, review.sock, extended))
        check_rebind(w)
        w.command("BEGIN", "BEGIN", b"T")
        w.command(f"UPDATE {TABLE} SET qty=1 WHERE k=6", "UPDATE 1", b"T")
        w.query(SELECT + CASES[1][0] + ORDER, rows=[("3",), ("5",), ("6",), ("1",)], tag="SELECT 4", ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
            check_plan(w)
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_results(w)
        check_rebind(w)
        check_policy(w)
        w.command(f"DROP TABLE {TABLE}", "DROP TABLE")
        w.command("DROP ROLE branch_reader", "DROP ROLE")
        print("STORED_BOOLEAN_FILTER_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
