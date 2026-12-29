#!/usr/bin/env python3
"""Reject empty DML and verify soak results against an independent SQL engine."""
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
import struct
import tempfile
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "soak_client", Path(__file__).resolve().parents[1] / "scripts/soak_client.py")
client = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client)


def reject(action, message):
    try:
        action()
    except RuntimeError as error:
        assert message in str(error), error
    else:
        raise AssertionError(f"accepted {message}")


class Response(io.BytesIO):
    def recv(self, length):
        return self.read(length)

    def sendall(self, query):
        assert query.startswith(b"Q") and query.endswith(b"\0")


def wire_checks():
    def message(kind, body):
        return kind + struct.pack("!I", len(body) + 4) + body

    ready = message(b"Z", b"I")
    update = message(b"C", b"UPDATE 1\0")
    client.simple_query(Response(update + ready), "UPDATE", "UPDATE 1", [])
    for packet, complaint in (
            (message(b"C", b"UPDATE 0\0") + ready, "UPDATE 0"),
            (message(b"C", b"UPDATE 1") + ready, "invalid command tag"),
            (update + update + ready, "expected UPDATE 1"),
            (message(b"E", b"C23505\0Mduplicate\0\0") + ready, "23505"),
            (update + message(b"Z", b"E"), "status b'E'"),
            (message(b"D", struct.pack("!Hi", 1, 4) + b"x") + ready, "invalid field length"),
            (b"C\0\0\0\3", "invalid message length")):
        reject(lambda: client.simple_query(Response(packet), "UPDATE", "UPDATE 1", []), complaint)
    row = message(b"D", struct.pack("!Hii", 2, -1, 0))
    select = row + message(b"C", b"SELECT 1\0") + ready
    client.simple_query(Response(select), "SELECT", "SELECT 1", [[None, ""]])
    reject(lambda: client.simple_query(Response(select), "SELECT", "SELECT 1", [["", ""]]),
           "mismatch at row 1")


def workload_checks(directory):
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE soak_t(id BIGINT PRIMARY KEY, worker INT, seq INT, payload TEXT)")
    now = 0

    def execute(sock, sql, tag, rows):
        nonlocal now
        now += 1
        result = db.execute(sql)
        action = sql.split()[0]
        actual = [[str(value) for value in row] for row in result.fetchall()]
        if action == "SELECT":
            assert tag == f"SELECT {len(actual)}", (sql, tag)
        else:
            assert result.rowcount == 1, (sql, result.rowcount)
            assert tag == ("INSERT 0 1" if action == "INSERT" else f"{action} 1"), tag
        assert rows == actual, (sql, rows, actual)

    with patch.object(client, "simple_query", execute), patch.object(client.time, "monotonic", lambda: now):
        # Stop at each possible point of the cycle, including the first
        # eviction forced by the size limit, then verify a combined read.
        for worker, operations in enumerate((8, 9, 10, 11, 512, 513, 518, 523), 1):
            result = client.run_worker(None, worker, operations, 0)
            assert result["ops"] == operations
            summary = directory / f"client_{worker}.json"
            summary.write_text(json.dumps(result))
        client.verify_workers(None, directory, worker)
        for change, complaint in (({"worker": 1}, "bad summary"), ({"errors": 1}, "bad summary"),
                                  ({"updates": 0}, "no updates"), ({"live": []}, "live rows"),
                                  ({"deletes": 1}, "operation counts")):
            summary.write_text(json.dumps({**result, **change}))
            reject(lambda: client.verify_workers(None, directory, worker), complaint)
    db.close()


if __name__ == "__main__":
    wire_checks()
    with tempfile.TemporaryDirectory() as work:
        workload_checks(Path(work))
    print("[SOAK] invalid replies, affected rows and recovered contents checked")
