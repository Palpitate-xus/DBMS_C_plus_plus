#!/usr/bin/env python3
"""COPY fires INSERT triggers once per statement, across input frames and errors."""
from pathlib import Path
from tempfile import TemporaryDirectory

from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import integer, row
from copy_protocol_e2e_test import begin_copy, state


def verify_visibility(review, wire):
    # An earlier row may reference a later row in the same COPY. A nested
    # trigger statement must not force immediate constraint checks too soon.
    sql, c, sock = wire.command, review.client, review.sock
    sql("CREATE TABLE nodes(id int PRIMARY KEY, parent int REFERENCES nodes(id))")
    sql("CREATE TABLE counts(seq bigserial, event text, n int)")
    for name, timing, scope in (("visit", "BEFORE", "ROW"), ("added", "AFTER", "ROW"),
                                ("batch", "AFTER", "STATEMENT")):
        sql(f"CREATE FUNCTION {name}_report() RETURNS trigger LANGUAGE plpgsql AS $$ "
            f"BEGIN INSERT INTO counts(event,n) SELECT '{name}',count(*)::int FROM nodes; "
            "RETURN NEW; END $$")
        sql(f"CREATE TRIGGER tr_{name} {timing} INSERT ON nodes FOR EACH {scope} "
            f"EXECUTE FUNCTION {name}_report()")
    for data, error in ((b"2\t1\n1\t1\n", None), (b"3\t9\n", "23503")):
        begin_copy(c, sock, "COPY nodes FROM STDIN", columns=2)
        sock.sendall(c.typed(b"d", data) + c.typed(b"c", b""))
        reply = c.read_until_ready(sock)
        if error:
            assert state(reply) == error and [k for k, _ in reply] == [b"E", b"Z"], reply
            assert reply[-1][1] == b"I"
        else:
            assert reply == [(b"C", b"COPY 2\0"), (b"Z", b"I")], reply
        wire.checks += 1
        sql("SELECT id,parent FROM nodes ORDER BY id", rows=[["1", "1"], ["2", "1"]])
        sql("SELECT event,n FROM counts ORDER BY seq",
            rows=[["visit", "0"], ["visit", "1"], ["added", "2"], ["added", "2"], ["batch", "2"]])


def main():
    review = Review("COPY_INSERT_STATEMENT")
    wire = BinaryCopy(review, "stock")
    c, sql = review.client, wire.command

    def load(*chunks, options="", count=0, error=None, ready=b"I", cancel=False):
        sock = review.sock
        begin_copy(c, sock, "COPY stock FROM STDIN" + options, columns=3)
        end = c.typed(b"f", b"discard batch\0") if cancel else c.typed(b"c", b"")
        sock.sendall(b"".join(c.typed(b"d", chunk) for chunk in chunks) + end)
        messages = c.read_until_ready(sock)
        result = [(k, v) for k, v in messages if k != b"N"]
        if error:
            assert [k for k, _ in result] == [b"E", b"Z"], result
            assert state(result) == error and result[-1][1] == ready, result
        else:
            assert result == [(b"C", f"COPY {count}\0".encode()), (b"Z", ready)], result
        wire.checks += 1

    events, stored = [], []

    def accepted(*rows):
        n = str(len(rows))
        events.append(["start", None, "0"])
        for key, units, note in rows:
            events.append(["row", str(key), n])
            stored.append([str(key), str(units), note])
        events.append(["end", None, n])

    def verify(ready=b"I"):
        sql("SELECT event,id,n FROM trace ORDER BY seq", rows=events, ready=ready)
        sql("SELECT * FROM stock ORDER BY id", rows=stored, ready=ready)
        sql("SELECT * FROM history ORDER BY id", rows=stored, ready=ready)

    try:
        sql("CREATE TABLE stock(id int PRIMARY KEY, units int, note text)")
        sql("CREATE TABLE history(id int, units int, note text)")
        sql("CREATE TABLE trace(seq bigserial, event text, id int, n int)")
        for name, timing, scope, body in (
            ("opening", "BEFORE", "FOR EACH STATEMENT",
             "INSERT INTO trace(event,n) VALUES('start',0);"),
            ("adjust", "BEFORE", "FOR EACH ROW",
             "IF NEW.id = 2 THEN RETURN NULL; END IF; NEW.units := NEW.units+5; RETURN NEW;"),
            ("each_item", "AFTER", "REFERENCING NEW TABLE AS taken FOR EACH ROW",
             "SELECT count(*) INTO nrows FROM taken; "
             "INSERT INTO trace(event,id,n) VALUES('row',NEW.id,nrows);"),
            ("closing", "AFTER", "REFERENCING NEW TABLE AS taken FOR EACH STATEMENT",
             "SELECT count(*) INTO nrows FROM taken; "
             "INSERT INTO trace(event,n) VALUES('end',nrows); "
             "INSERT INTO history SELECT id,units,note FROM taken;"),
        ):
            sql(f"CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ "
                f"DECLARE nrows int; BEGIN {body} RETURN NULL; END $$", tag="CREATE FUNCTION")
            sql(f"CREATE TRIGGER tr_{name} {timing} INSERT ON stock {scope} "
                f"EXECUTE FUNCTION {name}()", tag="CREATE TRIGGER")

        load()
        accepted()
        load(b"2\t1\tskip\n")
        accepted()
        verify()
        load(b'1,4,"first\n', b'line"\ninvalid,0,bad\n2,8,x\n', b"3,7,last",
             options=" (FORMAT csv, ON_ERROR ignore)", count=2)
        accepted((1, 9, "first\nline"), (3, 12, "last"))
        verify()
        wire.load([row(integer(4), integer(0), None), row(integer(5), integer(1), b"")],
                  extended=True)
        accepted((4, 5, None), (5, 6, ""))
        verify()
        with TemporaryDirectory() as directory:
            path = Path(directory) / "input.csv"
            path.write_bytes(b"6,2,file\n7,3,file\n")
            copy = f"COPY stock FROM '{path}' (FORMAT csv)"
            sql(copy, tag="COPY 2")
            accepted((6, 7, "file"), (7, 8, "file"))
            verify()
            path.write_bytes(b"")
            sql("BEGIN", ready=b"T")
            sql(copy, tag="COPY 0", ready=b"T")
            sql("COMMIT")
            accepted()
            verify()
            path.write_bytes(b"8,2,file\n7,3,duplicate\n")
            sql(copy, state="23505")
            verify()

        load(b"8\t1\tone\n", cancel=True, error="57014")
        load(b"8\t1\tone\nbad\t1\ttwo\n", error="22P02")
        load(b"8\t1\tone\n8\t1\ttwo\n", error="23505")
        verify()
        sql("CREATE FUNCTION reject_batch() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN RAISE EXCEPTION 'bad batch'; END $$")
        sql("CREATE TRIGGER zz_start BEFORE INSERT ON stock FOR EACH STATEMENT "
            "EXECUTE FUNCTION reject_batch()")
        load(b"8\t1\tone\n", error="P0001")
        verify()
        sql("DROP TRIGGER zz_start ON stock")
        sql("BEGIN", ready=b"T")
        sql("SAVEPOINT keep_stock", ready=b"T")
        sql("CREATE TRIGGER zz_fail AFTER INSERT ON stock FOR EACH STATEMENT "
            "EXECUTE FUNCTION reject_batch()", ready=b"T")
        load(b"8\t1\tone\n", error="P0001", ready=b"E")
        sql("ROLLBACK TO keep_stock", ready=b"T")
        verify(b"T")
        load(b"8\t2\tsaved\n", count=1, ready=b"T")
        accepted((8, 7, "saved"))
        verify(b"T")
        sql("COMMIT")
        sql("BEGIN", ready=b"T")
        load(b"9\t1\tuncommitted\n", count=1, ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, c)
            review.sock = review.server["sock"]
        else:
            sql("ROLLBACK")
        verify()
        verify_visibility(review, wire)
        print(f"COPY INSERT statement checks passed: {wire.checks}")
    finally:
        review.close()


if __name__ == "__main__":
    main()
