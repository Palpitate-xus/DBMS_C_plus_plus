#!/usr/bin/env python3
"""File COPY tags, read errors and statement rollback.

The optional --reference18 run requires a local PostgreSQL test instance
with access to the same temporary directory as the test process.
"""
from pathlib import Path
import tempfile
import uuid

from compat.numeric_type_review import Review


def main():
    review = Review("COPY_FILE_BATCH")
    client = review.client
    name = "copy_file_" + uuid.uuid4().hex
    clocks = name + "_times"
    handler = name + "_filter"

    def command(sql, tag=None, *, error=None, ready=b"I", extended=False):
        sock = review.sock
        if extended:
            sock.sendall(client.typed(b"P", b"\0" + sql.encode() + bytes(3)) +
                         client.typed(b"B", bytes(8)) + client.typed(b"E", bytes(5)) +
                         client.typed(b"S", b""))
            messages = client.read_until_ready(sock)
            assert messages[:2] == [(b"1", b""), (b"2", b"")], (sql, messages)
            messages = messages[2:]
        else:
            messages = client.simple_query(sock, sql)
        if error:
            assert [kind for kind, _ in messages] == [b"E", b"Z"], (sql, messages)
            assert review.runner.decode_wire_result(messages)[1] == error, (sql, messages)
            assert messages[-1] == (b"Z", ready), (sql, messages)
        else:
            assert messages == [(b"C", tag.encode() + b"\0"), (b"Z", ready)], (sql, messages)

    def rows(table, expected):
        sql = f"SELECT * FROM {table} ORDER BY 1"
        result = review.runner.decode_wire_result(client.simple_query(review.sock, sql))
        assert result[1] is None and result[0] == expected, (sql, result)

    try:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "input.csv"
            output = Path(directory) / "output.csv"
            load = f"COPY {name} FROM '{source}'"
            command(f"CREATE TABLE {name}(id integer PRIMARY KEY)", "CREATE TABLE")
            command(f"CREATE TABLE {clocks}(t timetz)", "CREATE TABLE")
            source.write_text("", encoding="ascii")
            command(load, "COPY 0")
            command(f"COPY {name} FROM '{directory}'", error="42809")
            source.write_text("12:34+08\n10:00 Bad/Zone\n", encoding="ascii")
            command(f"COPY {clocks} FROM '{source}'", error="22023")
            rows(clocks, [])

            # A duplicate in the last line must undo a prefix that spans leaves.
            data = "".join(f"{i}\n" for i in range(1, 321))
            source.write_text(data + "9\n", encoding="ascii")
            command(load, error="23505")
            rows(name, [])
            source.write_text(data, encoding="ascii")
            command(load, "COPY 320", extended=True)
            expected = [[str(i)] for i in range(1, 321)]
            rows(name, expected)
            command(f"COPY {name} TO '{output}'", "COPY 320")
            lines = output.read_text(encoding="ascii").splitlines()
            # The project's legacy file export includes a header by default.
            if review.server:
                assert lines.pop(0) == "id", lines[:2]
            assert sorted(map(int, lines)) == list(range(1, 321))

            command(f"CREATE FUNCTION {handler}() RETURNS trigger LANGUAGE plpgsql AS $$ "
                    "BEGIN IF NEW.id=322 THEN RETURN NULL; END IF; "
                    "IF NEW.id=324 THEN RAISE EXCEPTION 'reject row'; END IF; "
                    "RETURN NEW; END $$", "CREATE FUNCTION")
            command(f"CREATE TRIGGER watch BEFORE INSERT ON {name} FOR EACH ROW "
                    f"EXECUTE FUNCTION {handler}()", "CREATE TRIGGER")
            source.write_text("321\n322\n", encoding="ascii")
            command(load, "COPY 1")
            expected.append(["321"])
            rows(name, expected)
            command("BEGIN", "BEGIN", ready=b"T")
            command(f"INSERT INTO {name} VALUES(325)", "INSERT 0 1", ready=b"T")
            command("SAVEPOINT keep_first", "SAVEPOINT", ready=b"T")
            source.write_text("323\n324\n", encoding="ascii")
            command(load, error="P0001", ready=b"E")
            command("ROLLBACK TO SAVEPOINT keep_first", "ROLLBACK", ready=b"T")
            command("COMMIT", "COMMIT")
            expected.append(["325"])
            rows(name, expected)
            if review.server:
                # Check a committed file import alongside an uncommitted one.
                command("BEGIN", "BEGIN", ready=b"T")
                source.write_text("326\n327\n", encoding="ascii")
                command(load, "COPY 2", ready=b"T")
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server["sock"]
                rows(name, expected)
            print("COPY_FILE_BATCH passed")
    finally:
        if not review.server:
            client.simple_query(review.sock, "ROLLBACK")
            client.simple_query(review.sock, f"DROP TABLE IF EXISTS {name}, {clocks}")
            client.simple_query(review.sock, f"DROP FUNCTION IF EXISTS {handler}()")
        review.close()


if __name__ == "__main__":
    main()
