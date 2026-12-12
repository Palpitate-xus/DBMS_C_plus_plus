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
    items = name + "_items"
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
            # Use a pathname with mixed case and a quote. A CSV field, not a
            # physical line, determines where a newline belongs.
            csv_path = Path(directory) / "Input's Data.csv"
            quoted_path = str(csv_path).replace("'", "''")
            csv_in = f"""COPY {items} ("item,name",id,n) FROM '{quoted_path}'"""
            csv_out = f"""COPY {items} ("item,name",id,n) TO '{output}'"""
            command(f'''CREATE TABLE {items}(id integer PRIMARY KEY,
                    "item,name" text, n integer DEFAULT 17)''', "CREATE TABLE")
            csv_path.write_bytes(
                b'"item,name",id,n\r\n'
                b'"line one\r\nline ""two""",1,7\r\n'
                b',2,8\r\n"",3,9\r\nNULL,4,10\r\n"with,comma",5,11')
            command(csv_in + " WITH (FORMAT csv, HEADER MATCH)", "COPY 5", extended=True)
            expected_csv = [["1", 'line one\r\nline "two"', "7"], ["2", None, "8"],
                            ["3", "", "9"], ["4", "NULL", "10"], ["5", "with,comma", "11"]]
            rows(items, expected_csv)
            command(csv_out + " WITH (FORMAT csv, HEADER)", "COPY 5")
            assert output.read_bytes() == (
                b'"item,name",id,n\n"line one\r\nline ""two""",1,7\n'
                b',2,8\n"",3,9\nNULL,4,10\n"with,comma",5,11\n')
            command(f"TRUNCATE {items}", "TRUNCATE TABLE")
            csv_path.write_bytes(output.read_bytes())
            command(csv_in + " (FORMAT csv, HEADER MATCH)", "COPY 5")
            rows(items, expected_csv)

            csv_path.write_bytes(b'wrong,id,n\nhello,6,8\n')
            command(csv_in + " (FORMAT csv, HEADER MATCH)", error="22P04")
            csv_path.write_bytes(b'ok,6,1\n"unclosed,7,8')
            command(csv_in + " (FORMAT csv)", error="22P04")
            csv_path.write_bytes(b'ok,6,1\ninvalid,7,\xff\n')
            command(csv_in + " (FORMAT csv)", error="22021")
            csv_path.write_bytes(b'six,6,1\ninvalid,7,bad\ninvalid,8,bad\n')
            command(csv_in + " (FORMAT csv, ON_ERROR ignore, REJECT_LIMIT 1, LOG_VERBOSITY silent)",
                    error="22P02")
            rows(items, expected_csv)
            csv_path.write_bytes(b'six|6|auto\nseven|bad|1\n"missing"|8|2\nmissing|9|3\n')
            command(csv_in + " (FORMAT csv, DELIMITER '|', NULL 'missing', DEFAULT 'auto', "
                    "ON_ERROR ignore, LOG_VERBOSITY silent)", "COPY 3")
            expected_csv += [["6", "six", "17"], ["8", "missing", "2"], ["9", None, "3"]]
            rows(items, expected_csv)
            command(csv_out + ''' (FORMAT csv, FORCE_QUOTE ("item,name"), NULL 'nil')''', "COPY 8")
            assert output.read_bytes().endswith(b'"six",6,17\n"missing",8,2\nnil,9,3\n')
            csv_path.write_bytes(b'10,"nil"\n11,nil\n')
            command(f"""COPY {items} (id,"item,name") FROM '{quoted_path}'
                    (FORMAT csv, NULL 'nil', FORCE_NULL ("item,name"), FORCE_NOT_NULL ("item,name"))""",
                    "COPY 2")
            expected_csv += [["10", None, "17"], ["11", "nil", "17"]]
            rows(items, expected_csv)

            # Fail before opening or truncating the output file.
            previous = output.read_bytes()
            command(csv_out + " (FORMAT csv, DELIMITER ',', QUOTE ',')", error="22023")
            command(f"COPY {items}(id,id) TO '{output}' (FORMAT csv)", error="42701")
            command(f"COPY {items}(id) TO '{output}' (FORMAT csv, FORCE_QUOTE (n))", error="42P10")
            assert output.read_bytes() == previous

            # Place the first quote, UTF-8 lead byte and CR on opposite sides
            # of 64 KiB reads. Compare bytes after exporting each record.
            for prefix, tail in [(b'"', b'""end"'), (b'"', '京"'.encode()), (b'', b'\r\n')]:
                data = prefix + b'x' * (65535-len(prefix)) + tail
                csv_path.write_bytes(data)
                command(f"TRUNCATE {items}", "TRUNCATE TABLE")
                command(f"ALTER TABLE {items} ALTER COLUMN id SET DEFAULT 1", "ALTER TABLE")
                command(f"""COPY {items} ("item,name") FROM '{quoted_path}' (FORMAT csv)""", "COPY 1")
                command(f"""COPY {items} ("item,name") TO '{output}' (FORMAT csv)""", "COPY 1")
                if tail == b'\r\n':
                    expected_bytes = data[:-2]
                elif tail.startswith(b'"'):
                    expected_bytes = data
                else:
                    expected_bytes = data[1:-1]
                assert output.read_bytes() == expected_bytes + b'\n'

            command(f"TRUNCATE {items}", "TRUNCATE TABLE")
            csv_path.write_bytes(b'left\\tright\t20\t3\n\\N\t21\t4\n')
            command(csv_in + " (FORMAT text)", "COPY 2")
            command(csv_out + " (FORMAT text)", "COPY 2")
            assert output.read_bytes() == csv_path.read_bytes()
            csv_path.write_bytes(b'22,"a ""quote""",5\n23,,6\n')
            load_csv = f"COPY {items} FROM '{quoted_path}' WITH (FORMAT csv)"
            command(load_csv, "COPY 2")
            committed = [["20", "left\tright", "3"], ["21", None, "4"],
                         ["22", 'a "quote"', "5"], ["23", None, "6"]]
            rows(items, committed)
            if review.server:
                command("BEGIN", "BEGIN", ready=b"T")
                csv_path.write_bytes(b'24,uncommitted,7\n')
                command(load_csv, "COPY 1", ready=b"T")
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server["sock"]
                rows(items, committed)

                # Existing bare file syntax uses a header on output and a
                # literal NULL marker. A quoted marker is ordinary text.
                csv_path.write_bytes(b'25,NULL,1\n26,"NULL",2\n27,"a\nb",3\n')
                command(f"COPY {items} FROM '{quoted_path}'", "COPY 3")
                rows(items, committed + [["25", None, "1"], ["26", "NULL", "2"],
                                        ["27", "a\nb", "3"]])
                command(f"COPY {items} TO '{output}'", "COPY 7")
                assert output.read_bytes().startswith(b'id,"item,name",n\n')
                assert output.read_bytes().endswith(csv_path.read_bytes())
            print("COPY_FILE_BATCH passed")
    finally:
        if not review.server:
            client.simple_query(review.sock, "ROLLBACK")
            client.simple_query(review.sock, f"DROP TABLE IF EXISTS {name}, {clocks}, {items}")
            client.simple_query(review.sock, f"DROP FUNCTION IF EXISTS {handler}()")
        review.close()


if __name__ == "__main__":
    main()
