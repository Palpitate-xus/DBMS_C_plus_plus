#!/usr/bin/env python3
"""PostgreSQL COPY ENCODING: byte maps, protocol, files and recovery."""
from pathlib import Path
import struct
import tempfile

from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, row
from copy_protocol_e2e_test import state


def pages():
    for i, iso in enumerate((1, 2, 3, 4, 9, 10, 13, 14, 15, 16), 1):
        yield f"LATIN{i}", f"ISO-8859-{iso}"
    for iso in range(5, 9):
        yield f"ISO_8859_{iso}", f"ISO-8859-{iso}"
    for number in (866, 874, *range(1250, 1259)):
        yield f"WIN{number}", f"cp{number}"
    yield "KOI8R", "koi8-r"
    yield "KOI8U", "koi8-u"


def main():
    review = Review("COPY_ENCODING")
    wire = BinaryCopy(review, "enc_rows")
    command, c = wire.command, review.client

    def transfer(sql, data, *, load=False, extended=False, error=None, ready=b"I",
                 width=1, count=1, binary=False, chunk=31):
        sock = review.sock
        if extended:
            sock.sendall(c.typed(b"P", b"\0" + sql.encode() + bytes(3)) +
                         c.typed(b"B", bytes(8)) + c.typed(b"E", bytes(5)) +
                         (b"" if load else c.typed(b"S", b"")))
            assert c.read_message(sock) == (b"1", b""), sql
            assert c.read_message(sock) == (b"2", b""), sql
        else:
            sock.sendall(c.typed(b"Q", sql.encode() + b"\0"))
        reply = c.read_message(sock)
        fmt = int(binary)
        assert reply == (b"G" if load else b"H",
                         struct.pack("!bh", fmt, width) + struct.pack("!h", fmt) * width), (sql, reply)
        if load:
            sock.sendall(b"".join(c.typed(b"d", data[i:i + chunk]) for i in range(0, len(data), chunk))
                         + c.typed(b"c", b"") + (c.typed(b"S", b"") if extended else b""))
        messages = c.read_until_ready(sock)
        if error:
            assert [k for k, _ in messages] == [b"E", b"Z"], (sql, messages[:3])
            assert state(messages) == error and messages[-1] == (b"Z", ready), (sql, messages)
        else:
            assert messages[-2:] == [(b"C", f"COPY {count}\0".encode()), (b"Z", ready)], (sql, messages[-2:])
            if load:
                assert len(messages) == 2, sql
            else:
                assert messages[-3] == (b"c", b"") and all(k == b"d" for k, _ in messages[:-3]), sql
                result = b"".join(body for _, body in messages[:-3])
                assert result == data, (sql, result[:160], data[:160])
        wire.checks += 1

    try:
        command("CREATE TABLE enc_rows(v text)")
        valid = invalid = 0
        for page, codec in pages():
            # Construct expected Unicode independently of the engine's converter.
            raw = bytearray()
            for byte in range(128, 256):
                try:
                    bytes([byte]).decode(codec)
                    raw.append(byte)
                    valid += 1
                except UnicodeDecodeError:
                    transfer(f"COPY enc_rows FROM STDIN (ENCODING '{page}')",
                             b"first\n" + bytes([byte]) + b"\n", load=True, error="22P05")
                    invalid += 1
            data = bytes(raw) + b"\n"
            transfer(f"COPY enc_rows FROM STDIN (ENCODING '{page}')", data, load=True, chunk=1)
            command("SELECT v FROM enc_rows", rows=[[bytes(raw).decode(codec)]])
            transfer(f"COPY enc_rows TO STDOUT (ENCODING '{page}')", data)
            transfer(f"COPY (SELECT v FROM enc_rows) TO STDOUT (FORMAT csv, ENCODING '{page}')",
                     data, extended=True)
            command("TRUNCATE enc_rows")
        assert (valid, invalid) == (3255, 201)
        command("COPY enc_rows TO STDOUT (ENCODING 'windows')", state="22023")
        command("COPY enc_rows TO STDOUT (ENCODING 'does_not_exist')", state="22023")
        command("COPY enc_rows TO STDOUT (ENCODING 'LATIN1',ENCODING 'UTF8')", state="42601")
        transfer("COPY enc_rows TO STDOUT (ENCODING 'LATIN1',NULL '中')", b"", error="22P05")
        transfer("COPY (SELECT '中'::text) TO STDOUT (ENCODING 'LATIN1')", b"", error="22P05")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1')", b"abc\x00\n", load=True, error="22021")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1')", b"\\xe9\n", load=True, error="22021")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'ISO-8859-1')",
                 b"\xe9\\xc3\\xa9\\t\xe0\r\n", load=True, chunk=1)
        command("SELECT v FROM enc_rows", rows=[["éé\tà"]])
        transfer("COPY enc_rows TO STDOUT (ENCODING 'latin-1')", b"\xe9\xe9\\t\xe0\n")
        command("TRUNCATE enc_rows")
        raw = HEADER + row("東京".encode()) + TRAILER
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1',FORMAT binary)",
                 raw, load=True, binary=True)
        transfer("COPY enc_rows TO STDOUT (FORMAT binary,ENCODING 'LATIN1')", raw, binary=True)
        command("DROP TABLE enc_rows")
        command('CREATE TABLE enc_rows(id int, "café" text DEFAULT \'défaut\')')
        options = "FORMAT csv, ENCODING 'Windows-1252', NULL 'ø'"
        header = b"id,caf\xe9\n"
        csv = header + b'1,"\x80,\xe9\n""\x97"""\n2,\xf8\n3,"\xf8"\n'
        transfer(f"COPY enc_rows FROM STDIN ({options},HEADER MATCH)", csv, load=True,
                 extended=True, width=2, count=3, chunk=1)
        ordered = '(SELECT * FROM enc_rows ORDER BY id)'
        transfer(f"COPY {ordered} TO STDOUT ({options},HEADER)", csv, width=2, count=3)
        transfer(f"COPY enc_rows FROM STDIN ({options},DEFAULT 'ñ')", b"4,\xf1\n", load=True, width=2)
        command('SELECT "café" FROM enc_rows WHERE id=4', rows=[["défaut"]])
        command("BEGIN", ready=b"T")
        command("SAVEPOINT original", ready=b"T")
        transfer(f"COPY enc_rows FROM STDIN ({options},ON_ERROR ignore)",
                 b"5,valid\n6,\x81\n", load=True, error="22P05", width=2, ready=b"E")
        command("ROLLBACK TO original", ready=b"T")
        command("SELECT COUNT(*) FROM enc_rows", rows=[["4"]], ready=b"T")
        command("COMMIT")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "enc.csv"
            expected = csv + b"4,d\xe9faut\n"
            command(f"COPY {ordered} TO '{path}' ({options},HEADER)", tag="COPY 4")
            assert path.read_bytes() == expected
            command("TRUNCATE enc_rows")
            path.write_bytes(expected + b'5,"' + b'a' * 65536 + b'\x80"\n')
            command(f"COPY enc_rows FROM '{path}' ({options},HEADER MATCH)", tag="COPY 5")
            command('SELECT "café" FROM enc_rows WHERE id=5', rows=[["a" * 65536 + "€"]])
            transfer("COPY (SELECT * FROM enc_rows WHERE id=5) TO STDOUT (FORMAT csv, ENCODING 'WIN1252')",
                     b"5," + b"a" * 65536 + b"\x80\n", width=2)
            transfer("COPY (SELECT * FROM enc_rows WHERE id=5) TO STDOUT (FORMAT binary)",
                     HEADER + row(struct.pack("!i", 5), b"a" * 65536 + "€".encode()) + TRAILER,
                     width=2, binary=True, extended=True)
            command("DELETE FROM enc_rows WHERE id=5")
        if review.server:
            command("BEGIN", ready=b"T")
            transfer(f"COPY enc_rows FROM STDIN ({options})", b"6,\x80\n", load=True, width=2, ready=b"T")
            review.runner.restart_ours_after_crash(review.server, c)
            review.sock = review.server["sock"]
        transfer(f"COPY {ordered} TO STDOUT ({options},HEADER)", expected,
                 width=2, count=4, extended=True)
        command("DROP TABLE enc_rows")
        assert wire.checks == (373 if review.server else 371), wire.checks
        print("COPY_ENCODING", wire.checks, "valid bytes", valid, "unassigned", invalid)
    finally:
        review.close()


if __name__ == "__main__":
    main()
