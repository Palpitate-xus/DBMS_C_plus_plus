#!/usr/bin/env python3
"""COPY FROM filters converted rows before triggers and insertion. Use a fresh database."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def main():
    review = Review("COPY_WHERE")
    c = review.client
    commands = BinaryCopy(review, "stock")
    sql = commands.command

    def load(statement, data, width, *, count=0, error=None, binary=False,
             extended=False, ready=b"I", before=False, notices=0):
        sock = review.sock
        if extended:
            sock.sendall(c.typed(b"P", b"\0" + statement.encode() + bytes(3))
                         + c.typed(b"B", bytes(8)) + c.typed(b"E", bytes(5)))
            assert c.read_message(sock) == (b"1", b"")
            assert c.read_message(sock) == (b"2", b"")
        else:
            sock.sendall(c.typed(b"Q", statement.encode() + b"\0"))
        first = c.read_message(sock)
        if first[0] == b"G":
            assert first[1] == pack("!bh", binary, width) + pack("!h", binary) * width, first
            sock.sendall(b"".join(c.typed(b"d", data[i:i+3]) for i in range(0, len(data), 3))
                         + c.typed(b"c", b"") + (c.typed(b"S", b"") if extended else b""))
            reply = c.read_until_ready(sock)
        else:
            if extended:
                sock.sendall(c.typed(b"S", b""))
            reply = [first] + c.read_until_ready(sock)
        assert (first[0] == b"E") == before, (statement, first, reply)
        assert sum(k == b"N" for k, v in reply) == notices, (statement, reply)
        reply = [(k, v) for k, v in reply if k != b"N"]
        if error:
            assert [k for k, v in reply] == [b"E", b"Z"], (statement, reply)
            assert review.runner.decode_wire_result(reply)[1] == error, (statement, reply)
            assert reply[-1] == (b"Z", ready)
        else:
            assert reply == [(b"C", f"COPY {count}\0".encode()), (b"Z", ready)], (statement, reply)
        commands.checks += 1

    try:
        sql("CREATE TABLE stock(id int PRIMARY KEY, units int DEFAULT 5 CHECK (units>0), note text)")
        sql("CREATE TABLE audit(seq bigserial, kind text, n int)")
        sql("""CREATE FUNCTION adjust() RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN INSERT INTO audit(kind,n) VALUES('before',NEW.id);
               NEW.units := NEW.units + 10; RETURN NEW; END $$""")
        sql("CREATE TRIGGER adjust BEFORE INSERT ON stock FOR EACH ROW EXECUTE FUNCTION adjust()")
        sql("""CREATE FUNCTION record_batch() RETURNS trigger LANGUAGE plpgsql AS $$
               DECLARE n int; BEGIN SELECT count(*) INTO n FROM accepted;
               INSERT INTO audit(kind,n) VALUES('batch',n); RETURN NULL; END $$""")
        sql("CREATE TRIGGER log_batch AFTER INSERT ON stock REFERENCING NEW TABLE AS accepted "
            "FOR EACH STATEMENT EXECUTE FUNCTION record_batch()")
        copy = "COPY stock FROM STDIN"
        load(copy + " WHERE units >= 5 AND note IS NOT NULL",
             b"1\t4\tskip\n2\t5\tyes\n2\t-30\tduplicate\n4\t\\N\tnull\n5\t7\t\\N\n", 3, count=1)
        load(copy + " WHERE NULL", b"6\t2\tdrop\n", 3)
        load(copy + " WHERE false", b"", 3)
        load("COPY stock(note,id) FROM STDIN WITH (FORMAT csv, HEADER MATCH) "
             "WHERE stock.units=5 AND note LIKE 'ok%'",
             b'note,id\n"ok,\nfile",7\nother,8\n', 2, count=1)
        load(copy + " (FORMAT csv, DEFAULT 'D', ON_ERROR ignore, REJECT_LIMIT 1) "
             "WHERE units=5 AND note='x;y' /* ; */", b"9,D,x;y\n10,bad,x;y\n11,2,y\n", 3, count=1, notices=1)
        load(copy + " (FORMAT binary) WHERE units BETWEEN 2 AND 4",
             HEADER + row(integer(12), integer(3), b"good") + row(integer(13), None, None) + TRAILER,
             3, count=1, extended=True, binary=True)
        sql("SELECT kind,n FROM audit ORDER BY seq",
            rows=[["before", "2"], ["batch", "1"], ["batch", "0"], ["batch", "0"],
                  ["before", "7"], ["batch", "1"], ["before", "9"], ["batch", "1"],
                  ["before", "12"], ["batch", "1"]])
        expected = [["2", "15", "yes"], ["7", "15", "ok,\nfile"], ["9", "15", "x;y"], ["12", "13", "good"]]
        read = "SELECT id,units,note FROM stock ORDER BY id"
        sql(read, rows=expected)
        for condition, code in [
            ("units", "42804"), ("missing > 0", "42703"), ("units IN (SELECT 1)", "0A000"),
            ("(SELECT true)", "0A000"), ("sum(units)>0", "42803"),
            ("row_number() OVER ()>0", "42P20"), ("id>0 ORDER BY id", "42601"),
            ("id>1 LIMIT 2", "42601"), ("", "42601"), ("id>1 AND 1/0>0", "22012"),
        ]:
            load(copy + " WHERE " + condition, b"", 3, error=code, before=True)
        sql("COPY stock TO STDOUT WHERE id>2", state="42601")
        load(copy + " WHERE false", b"17\tbad\tunused\n", 3, error="22P02")
        load(copy + " (ON_ERROR ignore) WHERE 10/units>0", b"18\t2\tx\n19\t0\ty\n", 3, error="22012")
        load(copy + " WHERE true", b"20\t3\tfirst\n20\t4\tsecond\n", 3, error="23505")
        sql(read, rows=expected)
        sql("SELECT count(*) FROM audit", rows=[["10"]])
        sql("CREATE TABLE calc(id int, twice int GENERATED ALWAYS AS (id*2) STORED)")
        load("COPY calc FROM STDIN WHERE twice>0", b"", 1, before=True, error="42P10")
        sql("CREATE TABLE limits(k bigint)")
        numbers = b"-9223372036854775808\n-3\n-2\n0\n9007199254740992\n9007199254740993\n9223372036854775807\n\\N\n"
        for condition, result in [
            ("k > 9007199254740992", ["9007199254740993", "9223372036854775807"]),
            ("k < -3", ["-9223372036854775808"]),
            ("k IS NULL OR (-3 <= k AND k < 0)", ["-3", "-2", None]),
            ("k IN (0, -3, NULL)", ["-3", "0"]),
            ("k BETWEEN -3 AND -2", ["-3", "-2"]),
            ("k + 0 = 9007199254740993", ["9007199254740993"]),
        ]:
            load("COPY limits FROM STDIN WHERE " + condition, numbers, 1, count=len(result))
            sql("SELECT k FROM limits ORDER BY k NULLS LAST", rows=[[n] for n in result])
            sql("TRUNCATE limits")
        sql("CREATE ROLE loader")
        sql("GRANT INSERT ON calc TO loader")
        sql("SET ROLE loader")
        load("COPY calc FROM STDIN WHERE id>1", b"", 1, before=True, error="42501")
        sql("RESET ROLE")
        sql("GRANT SELECT(id) ON calc TO loader")
        sql("SET ROLE loader")
        load("COPY calc FROM STDIN WHERE id>1", b"1\n2\n", 1, count=1)
        sql("RESET ROLE")
        sql("SELECT * FROM calc", rows=[["2", "4"]])
        with TemporaryDirectory() as directory:
            path = Path(directory) / "rows.csv"
            path.write_bytes(b"21,4,file\n22,1,skip\n")
            statement = f"COPY stock FROM '{path}' (FORMAT csv) WHERE units>2"
            sql(statement, tag="COPY 1")
            expected.append(["21", "14", "file"])
            path.write_bytes(b"23,4,file\n24,bad,skip\n")
            sql(statement, state="22P02")
        sql("BEGIN", ready=b"T")
        sql("SAVEPOINT retry", ready=b"T")
        load(copy + " WHERE id > 1", b"25\t4\tx\n2\t7\ty\n", 3, error="23505", ready=b"E")
        sql("ROLLBACK TO retry", ready=b"T")
        load(copy + " WHERE id > 1", b"26\t4\tx\n", 3, count=1, ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, c)
            review.sock = review.server["sock"]
        else:
            sql("ROLLBACK")
        sql(read, rows=expected)
        sql("SELECT count(*) FROM audit", rows=[["12"]])
        print(f"COPY FROM WHERE passed {commands.checks} checks")
    finally:
        review.close()


if __name__ == "__main__":
    main()
