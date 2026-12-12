#!/usr/bin/env python3
"""COPY signed integer text grammar, SQLSTATE and statement atomicity."""

import importlib.util
from pathlib import Path
import socket
import struct
import sys
import uuid


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "copy_integer_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = "--reference" in sys.argv[1:]
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=120)
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
        server = {"sock": sock}
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    created = []

    def query(sql, expected=None):
        result = runner.decode_wire_result(client.simple_query(sock, sql))
        assert result[1] is None, (sql, result)
        if expected is not None:
            assert result[0] == expected, (sql, result[0], expected)

    def copy(table, records, state=None):
        sql = f"COPY {table}(id,v) FROM STDIN;".encode()
        sock.sendall(client.typed(b"Q", sql + b"\0"))
        assert client.read_message(sock) == (
            b"G", b"\0" + struct.pack("!H", 2) + b"\0\0" * 2)
        lines = []
        for identifier, value in records:
            field = ("\\N" if value is None else value.replace("\\", "\\\\")
                     .replace("\t", "\\t").replace("\n", "\\n")
                     .replace("\r", "\\r"))
            lines.append(str(identifier) + "\t" + field + "\n")
        sock.sendall(client.typed(b"d", "".join(lines).encode()) + client.typed(b"c", b""))
        messages = client.read_until_ready(sock)
        result = runner.decode_wire_result(messages)
        assert result[1] == state, (records, result)
        assert messages[-1] == (b"Z", b"I"), messages[-1]
        if state is None:
            assert result[4] == "COPY " + str(len(records)), result
        else:
            assert not any(kind == b"C" for kind, _ in messages), messages

    try:
        specifications = [
            ("SMALLINT", "32768", "-32769",
             ["-32768", "32767", " +0x_Ff \t", "0o_10", "0b_10", "1_000", "010", None],
             ["-32768", "32767", "255", "8", "2", "1000", "10", None]),
            ("INT", "2147483648", "-2147483649",
             ["-2147483648", "2147483647", "-0x_80", "0O_10", "+0b_110", "2_147_483_647", " 42\t", None],
             ["-2147483648", "2147483647", "-128", "8", "6", "2147483647", "42", None]),
            ("BIGINT", "9223372036854775808", "-9223372036854775809",
             ["-9223372036854775807", "9223372036854775807", "0x7fff_ffff_ffff_ffff", "-0X7fff_ffff_ffff_ffff", "-0b_1000", "0o_777", "1_000", None],
             ["-9223372036854775807", "9223372036854775807", "9223372036854775807", "-9223372036854775807", "-8", "511", "1000", None]),
        ]
        for datatype, above, below, inputs, outputs in specifications:
            table = "copy_int_" + uuid.uuid4().hex
            query(f"CREATE TABLE {table}(id INT PRIMARY KEY,v {datatype});")
            created.append(table)
            for invalid in ("bad", "", "1.2", "1__2", "0x__ff", "+ 1", "0b2", "0o8"):
                copy(table, [(1000, "1"), (1001, invalid)], "22P02")
                query(f"SELECT id,v FROM {table};", [])
            for overflow in (above, below, "999999999999999999999999999999999999"):
                copy(table, [(1000, "1"), (1001, overflow)], "22003")
                query(f"SELECT id,v FROM {table};", [])
            copy(table, list(enumerate(inputs, 1)))
            expected = [[str(i), value] for i, value in enumerate(outputs, 1)]
            query(f"SELECT id,v FROM {table} ORDER BY id;", expected)
            copy(table, [(1000, "1"), (1001, "bad")], "22P02")
            query(f"SELECT id,v FROM {table} ORDER BY id;", expected)
            query(f"DROP TABLE {table};")
            created.remove(table)

        # Cross multiple index leaves and CopyData messages. Failure in the
        # last message must undo every prior message, even with ON_ERROR.
        table = "copy_batch_" + uuid.uuid4().hex
        query(f"CREATE TABLE {table}(id INT PRIMARY KEY,v INT NOT NULL CHECK(v>0))")
        created.append(table)
        query(f"CREATE INDEX {table}_v ON {table}(v)")
        query(f"INSERT INTO {table} VALUES (0,1)")

        def batch(start, suffix, *, error=None, ready=b"I", extended=False, ignore=False):
            options = " (ON_ERROR ignore, LOG_VERBOSITY silent)" if ignore else ""
            sql = f"COPY {table}(id,v) FROM STDIN{options}".encode() + b"\0"
            if extended:
                sock.sendall(client.typed(b"P", b"\0" + sql + b"\0\0") +
                             client.typed(b"B", bytes(8)) +
                             client.typed(b"E", bytes(5)) + client.typed(b"H", b""))
                assert client.read_message(sock) == (b"1", b"")
                assert client.read_message(sock) == (b"2", b"")
            else:
                sock.sendall(client.typed(b"Q", sql))
            assert client.read_message(sock) == (b"G", b"\0\0\2" + bytes(4))
            data = "".join(f"{i}\t{i+1}\n" for i in range(start, start+320)).encode()
            frames = [client.typed(b"d", data[i:i+173]) for i in range(0, len(data), 173)]
            frames.extend([client.typed(b"d", suffix), client.typed(b"c", b"")])
            if extended:
                frames.append(client.typed(b"S", b""))
            sock.sendall(b"".join(frames))
            messages = client.read_until_ready(sock)
            if error:
                assert [kind for kind, _ in messages] == [b"E", b"Z"], messages
                assert runner.decode_wire_result(messages)[1] == error, messages
            else:
                assert messages == [(b"C", b"COPY 320\0"), (b"Z", ready)], messages
            assert messages[-1] == (b"Z", ready), messages

        def verify(last):
            query(f"SELECT id,v FROM {table} ORDER BY id",
                  [[str(i), str(i+1)] for i in range(last+1)])
            query(f"SELECT v FROM {table} WHERE id=320", [["321"]] if last >= 320 else [])
            query(f"SELECT id FROM {table} WHERE v=257", [["256"]] if last >= 256 else [])
            query(f"SELECT id FROM {table} WHERE v=641", [])

        batch(1, b"0\t5\n", error="23505")
        verify(0)
        batch(1, b"321\t0\n", error="23514", extended=True, ignore=True)
        verify(0)
        query("BEGIN")
        query(f"INSERT INTO {table} VALUES(-1,1)")
        query("SAVEPOINT before_load")
        batch(1, b"321\tbad\n10\t11\n", error="23505", ready=b"E", extended=True, ignore=True)
        query("ROLLBACK TO SAVEPOINT before_load")
        query(f"SELECT id FROM {table} ORDER BY id", [["-1"], ["0"]])
        batch(1, b"321\tbad\n", ready=b"T", ignore=True)
        query(f"SELECT count(*) FROM {table}", [["322"]])
        query("ROLLBACK TO SAVEPOINT before_load")
        query(f"SELECT id FROM {table} ORDER BY id", [["-1"], ["0"]])
        query("ROLLBACK")
        verify(0)
        batch(1, b"", extended=True)
        verify(320)
        query("BEGIN")
        batch(321, b"", ready=b"T")
        query(f"SELECT id FROM {table} WHERE v=641", [["640"]])
        if reference:
            query("ROLLBACK")
        else:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
        verify(320)
        batch(321, b"641\tbad\n", error="22P02")
        verify(320)
        query(f"DROP TABLE {table}")
        created.remove(table)
        print("[COPY INTEGER INPUT " +
              ("PG18 ORACLE" if reference else "PROTOCOL E2E") + "] passed")
    finally:
        if reference:
            try:
                client.simple_query(sock, "ROLLBACK;")
                for table in reversed(created):
                    client.simple_query(sock, f"DROP TABLE {table};")
            finally:
                sock.close()
        else:
            runner.stop_ours(server)


if __name__ == "__main__":
    main()
