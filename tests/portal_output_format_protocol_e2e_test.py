#!/usr/bin/env python3
"""A portal advertises its requested formats before it has any output rows."""
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review("portal_output_format")
    try:
        w = Wire(review.client, review.sock)
        w.command("CREATE TABLE fmt_source(n int PRIMARY KEY)", "CREATE TABLE")
        w.command("INSERT INTO fmt_source VALUES(1),(2)", "INSERT 0 2")
        w.command("CREATE SEQUENCE fmt_seq", "CREATE SEQUENCE")

        def run(sql, fmt, kinds, *, state=None, limit=0, ready=b"I"):
            frames = w.exchange(w.parse(sql) + w.bind(result_format=fmt) + w.describe_portal() +
                                w.packet(b"E", b"\0" + struct.pack("!I", limit)) + w.packet(b"S"))
            assert b"".join(k for k, _ in frames) == kinds, (sql, frames)
            assert frames[-1] == (b"Z", ready), (sql, frames)
            assert review.runner.decode_wire_result(frames)[1] == state, (sql, frames)
            fields = review.client.row_description_fields(frames)
            assert fields and all(field[-1] == fmt for field in fields), (sql, fields)
            return frames

        for suffix in (" WHERE false", " LIMIT 0"):
            result = run("SELECT nextval('fmt_seq') FROM fmt_source" + suffix, 2, b"12TCZ")
            assert result[-2] == (b"C", b"SELECT 0\0"), result
        run("SELECT NULL::integer", 2, b"12TEZ", state="22023")
        for limit in (0, 1):
            w.command("BEGIN", "BEGIN", b"T")
            w.command("SAVEPOINT keep", "SAVEPOINT", b"T")
            run("SELECT nextval('fmt_seq') FROM fmt_source", 2, b"12TEZ",
                state="22023", limit=limit, ready=b"E")
            w.command("ROLLBACK TO SAVEPOINT keep", "ROLLBACK", b"T")
            w.query("SELECT currval('fmt_seq')", rows=[(str(limit + 1),)], ready=b"T")
            w.command("COMMIT", "COMMIT")
        for fmt in (0, 1):
            run("SELECT nextval('fmt_seq') FROM fmt_source", fmt, b"12TDDCZ")
        w.query("SELECT currval('fmt_seq')", rows=[("6",)])
        # Each Execute reports its own count, including after exhaustion.
        for sql, limits, kinds, tags in (
            ("SELECT 1", (1, 1), b"12TDsCZ", ["SELECT 0"]),
            ("SELECT 1", (2, 0), b"12TDCCZ", ["SELECT 1", "SELECT 0"]),
            ("VALUES (1),(2)", (1, 1, 1), b"12TDsDsCZ", ["SELECT 0"]),
            ("SELECT n FROM fmt_source ORDER BY n", (1, 0), b"12TDsDCZ", ["SELECT 1"]),
            ("INSERT INTO fmt_source VALUES (3),(4) RETURNING n",
             (1, 0), b"12TDsDCZ", ["INSERT 0 1"]),
        ):
            requests = b"".join(w.packet(b"E", b"\0" + struct.pack("!I", n)) for n in limits)
            frames = w.exchange(w.parse(sql) + w.bind() + w.describe_portal() + requests + w.packet(b"S"))
            assert b"".join(k for k, _ in frames) == kinds, (sql, frames)
            assert [p for k, p in frames if k == b"C"] == [t.encode() + b"\0" for t in tags], frames
        w.query("SELECT n FROM fmt_source ORDER BY n", rows=[("1",), ("2",), ("3",), ("4",)], tag="SELECT 4")
        print("Portal result formats, paging, empty results and sequence effects passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
