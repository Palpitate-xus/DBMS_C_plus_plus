#!/usr/bin/env python3
"""Exercise page filtering across page boundaries, portals, snapshots and restart."""
import re
import socket
from struct import pack

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


SIZE = 2048
LONG = "松" * 3000
TABLE = "page_filter_rows"
FIELDS = [("id", 23), ("note", 25), ("qty", 21)]
SELECT = f"SELECT id,note,qty FROM {TABLE} WHERE "
ORDER = " ORDER BY qty,id"


def data(i):
    note = {64: None, 129: "", 510: "NULL", 1024: LONG, 1500: "O'Brien"}.get(i, "青木")
    return str(i), note, None if i % 127 == 0 else str(i % 7)


def ordered(ids):
    return [data(i) for i in sorted(ids, key=lambda i: (i % 127 == 0, 0 if i % 127 == 0 else i % 7, i))]


def populate(w):
    w.command(f"CREATE TABLE {TABLE}(id integer, note text, qty smallint)", "CREATE TABLE")
    for start in range(0, SIZE, 128):
        values = []
        for i in range(start, start + 128):
            key, note, qty = data(i)
            literal = "NULL" if note is None else "'" + note.replace("'", "''") + "'"
            values.append(f"({key},{literal},{qty or 'NULL'})")
        w.command(f"INSERT INTO {TABLE} VALUES " + ",".join(values), "INSERT 0 128")


def check_values(w):
    for condition, ids in [
            ("id>=2045", range(2045, SIZE)),
            ("id<0", []),
            ("note IS NULL OR note='NULL' OR note=''", [64, 129, 510]),
            ("length(note)=3000 OR note='O''Brien'", [1024, 1500]),
            ("qty IS NULL OR id=1024", [*range(0, SIZE, 127), 1024]),
            ("note<>'青木' AND id>128", [129, 510, 1024, 1500]),
            ("id IN (0,64,129,510,1024,1500,2047)", [0, 64, 129, 510, 1024, 1500, 2047])]:
        w.query(SELECT + condition + ORDER, rows=ordered(ids), fields=FIELDS, tag=f"SELECT {len(ids)}")
    w.query(SELECT + "id>=2045 ORDER BY id", fields=FIELDS, rows=[data(i) for i in range(2045, SIZE)],
            tag="SELECT 3")


def check_stats(w):
    def reads():
        result = runner.decode_wire_result(w.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
        assert result[1] is None
        row, = [r for r in result[0] if r[0] == TABLE]
        return int(row[2])

    for condition, matched in [("id>=2045", 3), ("id<0", 0), ("qty IS NULL OR id=1024", 18)]:
        before = reads()
        frames = w.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + SELECT + condition + ORDER)
        rows, code, _, _, tag = runner.decode_wire_result(frames)
        assert code is None and tag == "EXPLAIN", frames
        plan = [line for line, in rows]
        scan, = [line for line in plan if "TableScan" in line]
        assert f"actual rows={SIZE} " in scan, plan
        pages = re.search(r"filterPagesRead=(\d+)", scan)
        rejected = re.search(r"pageRowsRejected=(\d+)", scan)
        assert pages and int(pages[1]) > 1, plan
        assert rejected and int(rejected[1]) == SIZE - matched, plan
        assert any("StoredFilter" in line and f"actual rows={matched} " in line for line in plan), plan
        assert reads() - before == SIZE, condition


def check_portal(w):
    w.command("BEGIN", "BEGIN", b"T")
    sql = SELECT + "id IN (64,129,510,1024,1500,2047)"
    ids = [64, 129, 510, 1024, 1500, 2047]
    frames = w.exchange(w.parse(sql) + w.bind() + w.describe_portal() + w.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"Z"], frames
    for start, limit in [(0, 1), (1, 3), (4, 0)]:
        frames = w.exchange(w.packet(b"E", b"\0" + pack("!I", limit)) + w.packet(b"S"))
        expected = ids[start:start + limit] if limit else ids[start:]
        values = runner.decode_wire_result(frames)
        assert values[0] == [list(data(i)) for i in expected] and values[1] is None
        assert frames[-1] == (b"Z", b"T")
        assert frames[-2] == ((b"s", b"") if limit else (b"C", b"SELECT 2\0")), frames[-2]
    w.command("COMMIT", "COMMIT")


def check_snapshot(review, w):
    if review.server:
        address = ("127.0.0.1", review.server["port"])
    else:
        host, port, user, database, password = review.runner._reference_connection_settings()
        address = host, port
    with socket.create_connection(address, timeout=review.runner.wire_timeout()) as sock:
        if review.server:
            review.client.startup(sock, "alice", "info")
        else:
            review.client.startup_reference(sock, user, database, password)
        other = Wire(review.client, sock)
        sql = SELECT + "id=64 OR note='changed'" + ORDER
        w.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        w.query(sql, fields=FIELDS, rows=[data(64)], ready=b"T")
        other.command(f"UPDATE {TABLE} SET note='changed' WHERE id=2000", "UPDATE 1")
        w.query(sql, fields=FIELDS, rows=[data(64)], ready=b"T")
        w.command("COMMIT", "COMMIT")
        w.query(sql, fields=FIELDS, rows=[data(64), ("2000", "changed", "5")], tag="SELECT 2")
        other.command(f"UPDATE {TABLE} SET note='青木' WHERE id=2000", "UPDATE 1")


def main():
    review = Review("page_filter")
    try:
        w = Wire(review.client, review.sock)
        populate(w)
        for extended in (False, True):
            check_values(Wire(review.client, review.sock, extended))
        check_portal(w)
        check_snapshot(review, w)
        w.command("BEGIN", "BEGIN", b"T")
        w.command(f"DELETE FROM {TABLE} WHERE id=1024", "DELETE 1", b"T")
        w.query(SELECT + "id=1024" + ORDER, rows=[], tag="SELECT 0", ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
            check_stats(w)
        else:
            w.command("ROLLBACK", "ROLLBACK")
        check_values(w)
        w.command(f"DROP TABLE {TABLE}", "DROP TABLE")
        print("PAGE_FILTER_COMPLETE")
    finally:
        review.close()


if __name__ == "__main__":
    main()
