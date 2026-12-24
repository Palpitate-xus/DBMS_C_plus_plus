#!/usr/bin/env python3
"""Verify every COPY OUT frame across batch boundaries, errors and recovery."""
import struct

from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row
from copy_protocol_e2e_test import state


def main():
    review = Review("COPY_DATA_BATCH")
    client = review.client
    wire = BinaryCopy(review, "batch_rows")
    command = wire.command
    frames = 0

    def export(sql, bodies, *, width=1, binary=False, extended=False, count=None, error=None, ready=b"I"):
        nonlocal frames
        sock = review.sock
        if extended:
            sock.sendall(client.typed(b"P", b"\0" + sql.encode() + bytes(3)) +
                         client.typed(b"B", bytes(8)) + client.typed(b"E", bytes(5)) +
                         client.typed(b"S", b""))
            assert client.read_message(sock) == (b"1", b""), sql
            assert client.read_message(sock) == (b"2", b""), sql
        else:
            sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        fmt = int(binary)
        assert client.read_message(sock) == (
            b"H", struct.pack("!bh", fmt, width) + struct.pack("!h", fmt) * width), sql
        for i, body in enumerate(bodies):
            k, value = client.read_message(sock)
            assert (k, value) == (b"d", body), (sql, i, k, len(value), value[:60], len(body), body[:60])
            frames += 1
        tail = client.read_until_ready(sock)
        if error:
            assert [k for k, _ in tail] == [b"E", b"Z"], (sql, [k for k, _ in tail][:5])
            assert state(tail) == error and tail[-1] == (b"Z", ready), (sql, tail[-2:])
        else:
            rows = len(bodies) if count is None else count
            assert tail == [(b"c", b""), (b"C", f"COPY {rows}\0".encode()), (b"Z", ready)], (
                sql, [k for k, _ in tail][:5])
        wire.checks += 1

    try:
        command("CREATE TABLE batch_rows(id int, v text)")
        target = "(SELECT v FROM batch_rows ORDER BY id)"
        export(f"COPY {target} TO STDOUT", [])
        export(f"COPY {target} TO STDOUT (FORMAT binary)", [HEADER + TRAILER],
               binary=True, count=0, extended=True)
        # A one-column text record includes the newline and a five-byte frame header.
        values = ["a" * n for n in (8185, 0, 8186, 8187, 65536, 1)]
        values += [None if i % 41 == 0 else f"商品{i}" for i in range(1025)]
        raw = [None if v is None else v.encode() for v in values]
        wire.begin("COPY batch_rows FROM STDIN (FORMAT binary)", b"G", 2, False)
        payload = HEADER + b"".join(row(integer(i), v) for i, v in enumerate(raw)) + TRAILER
        review.sock.sendall(client.typed(b"d", payload) + client.typed(b"c", b""))
        assert client.read_until_ready(review.sock) == [(b"C", f"COPY {len(raw)}\0".encode()), (b"Z", b"I")]
        wire.checks += 1
        text = [(v if v is not None else b"\\N") + b"\n" for v in raw]
        csv = [b"v\n"] + [(b"" if v is None else b'""' if not v else v.encode("gb18030")) + b"\n"
                          for v in values]
        binary = [row(v) for v in raw] + [TRAILER]
        binary[0] = HEADER + binary[0]
        for extended in (False, True):
            export(f"COPY {target} TO STDOUT", text, extended=extended)
            export(f"COPY {target} TO STDOUT (FORMAT csv, HEADER, ENCODING 'GB18030')",
                   csv, count=len(values), extended=extended)
            export(f"COPY {target} TO STDOUT (FORMAT binary)", binary, binary=True,
                   count=len(values), extended=extended)
            # A later conversion error must preserve earlier queued rows and the CSV header.
            command("BEGIN", ready=b"T")
            command("SAVEPOINT s", ready=b"T")
            export(f"COPY {target} TO STDOUT (FORMAT csv, HEADER, ENCODING 'LATIN1')",
                   csv[:8], error="22P05", ready=b"E", extended=extended)
            command("ROLLBACK TO s", ready=b"T")
            command("COMMIT")
            # The last successful rows are smaller than the send buffer.
            source = "(SELECT id FROM batch_rows ORDER BY id) AS ordered"
            for limit in (1, 73, 1029):
                sql = f"COPY (SELECT id, 12345/({limit}-id) FROM {source}) TO STDOUT"
                good = [f"{i}\t{12345 // (limit-i)}\n".encode() for i in range(limit)]
                export(sql, good, width=2, extended=extended, error="22012")
            command("SELECT 1", rows=[["1"]])
        if review.server:
            command("BEGIN", ready=b"T")
            command("DELETE FROM batch_rows", ready=b"T")
            review.runner.restart_ours_after_crash(review.server, client)
            review.sock = review.server["sock"]
        export("COPY batch_rows (v) TO STDOUT", text)
        command("DROP TABLE batch_rows")
        print("COPY_DATA_BATCH", wire.checks, "checks", frames, "data messages")
    finally:
        review.close()


if __name__ == "__main__":
    main()
