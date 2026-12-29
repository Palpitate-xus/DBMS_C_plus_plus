#!/usr/bin/env python3
"""Soak client for DBMS_C_plus_plus (PostgreSQL wire protocol, v3).

Speaks the same startup/SCRAM/simple-query flow as tests/
postgres_protocol_test.py, but as a sustained load generator:

  usage: soak_client.py --host H --port P --user admin --pass admin \
                        --db soakdb --worker ID --duration S [--rate R]

Each worker owns a distinct key range. It checks every command tag and
read before recording its final live rows. A fresh server can compare all
workers' summaries against its actual contents using --verify-dir.
"""

import argparse
import base64
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import socket
import struct
import sys
import time


# ---------------------------------------------------------------------------
# Wire helpers (subset: startup, SCRAM auth, simple query)
# ---------------------------------------------------------------------------

def send_packet(sock, payload: bytes) -> None:
    sock.sendall(payload)


def recv_exact(sock, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("server closed connection")
        buf += chunk
    return buf


def recv_message(sock):
    kind = recv_exact(sock, 1)
    (length,) = struct.unpack("!I", recv_exact(sock, 4))
    if length < 4:
        raise RuntimeError(f"invalid message length {length}")
    body = recv_exact(sock, length - 4)
    return kind, body


def build_startup(user: str, database: str) -> bytes:
    params = {"user": user, "database": database, "client_encoding": "UTF8"}
    body = struct.pack("!I", 196608)
    for k, v in params.items():
        body += k.encode() + b"\x00" + v.encode() + b"\x00"
    body += b"\x00"
    return struct.pack("!I", len(body) + 4) + body


def scram_client_first(sock, user: str, cnonce: str) -> None:
    # SASLInitialResponse: mechanism name, int32 length, initial response.
    client_first_bare = "n=%s,r=%s" % (user, cnonce)
    initial = b"n,," + client_first_bare.encode()
    body = b"SCRAM-SHA-256\x00" + struct.pack("!i", len(initial)) + initial
    send_packet(sock, b"p" + struct.pack("!I", len(body) + 4) + body)


def run_scram(sock, user: str, password: str, cnonce: str) -> None:
    scram_client_first(sock, user, cnonce)

    # AuthenticationSASLContinue carries the server-first-message.
    kind, body = recv_message(sock)
    if kind == b"E":
        raise RuntimeError("auth rejected at SASL continue: %r" % body)
    assert kind == b"R", kind
    (code,) = struct.unpack("!I", body[:4])
    assert code == 11, code
    server_first = body[4:].rstrip(b"\x00").decode()
    attrs = dict(part.split("=", 1) for part in server_first.split(","))
    snonce = attrs["r"]
    salt = base64.b64decode(attrs["s"])
    iterations = int(attrs["i"])
    assert snonce.startswith(cnonce)

    client_first_bare = "n=%s,r=%s" % (user, cnonce)
    client_final_bare = "c=biws,r=" + snonce
    auth_msg = client_first_bare + "," + server_first + "," + client_final_bare
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    sign = hmac.new(stored_key, auth_msg.encode(), hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(client_key, sign))
    final = client_final_bare + ",p=" + base64.b64encode(proof).decode()
    send_packet(sock, b"p" + struct.pack("!I", len(final.encode()) + 4)
                + final.encode())

    # AuthenticationSASLFinal (server signature).
    kind, body = recv_message(sock)
    if kind == b"E":
        raise RuntimeError("auth rejected at SASL final: %r" % body)
    assert kind == b"R", kind
    (code,) = struct.unpack("!I", body[:4])
    assert code == 12, code



def finish_startup(sock):
    # Drain AuthenticationOk / parameter statuses / BackendKeyData until
    # ReadyForQuery.  Ordering of S/K relative to the final R varies, so
    # accept them in any order like the protocol regression does.
    while True:
        kind, body = recv_message(sock)
        if kind == b"Z":
            if body != b"I":
                raise RuntimeError(f"unexpected startup status {body!r}")
            return
        if kind == b"E":
            raise RuntimeError("post-auth error: %r" % body)
        # S, K, R(0) all fine in any order.
        if kind not in (b"S", b"K", b"R"):
            raise RuntimeError("unexpected post-auth message %r" % kind)


def connect(host: str, port: int, user: str, password: str, database: str):
    # Connect with retry: under a connection storm (all workers starting
    # at once) the accept queue + per-connection SCRAM PBKDF2 work can
    # exceed a single connect() timeout; backing off is correct client
    # behaviour, not a server fault.
    last_exc = None
    for attempt in range(3):
        try:
            sock = socket.create_connection((host, port), timeout=30)
            break
        except (socket.timeout, OSError) as exc:
            last_exc = exc
            time.sleep(0.5 * (attempt + 1))
    else:
        raise last_exc
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    send_packet(sock, build_startup(user, database))
    kind, body = recv_message(sock)
    if kind == b"E":
        fields = {}
        for part in body.split(b"\x00"):
            if part:
                fields[chr(part[0])] = part[1:].decode(errors="replace")
        raise RuntimeError("startup error: %s/%s: %s" % (
            fields.get("S"), fields.get("C"), fields.get("M")))
    if kind != b"R":
        raise RuntimeError("expected auth request, got %r" % kind)
    (code,) = struct.unpack("!I", body[:4])
    if code == 10:  # SASL
        cnonce = base64.b64encode(os.urandom(18)).decode()
        run_scram(sock, user, password, cnonce)
    elif code != 0:
        raise RuntimeError("unsupported auth code %d" % code)
    finish_startup(sock)
    return sock


def simple_query(sock, sql, expected_tag=None, expected_rows=None):
    query = sql.encode() + b"\0"
    send_packet(sock, b"Q" + struct.pack("!I", len(query) + 4) + query)
    rows = []
    tags = []
    while True:
        kind, body = recv_message(sock)
        if kind == b"E":
            fields = {part[:1]: part[1:].decode(errors="replace")
                      for part in body.split(b"\0") if part}
            raise RuntimeError(f"{sql}: {fields.get(b'C')} {fields.get(b'M')}")
        if kind == b"D":
            count, = struct.unpack_from("!H", body)
            offset = 2
            row = []
            for _ in range(count):
                size, = struct.unpack_from("!i", body, offset)
                offset += 4
                if size < -1 or offset + size > len(body):
                    raise RuntimeError(f"invalid field length {size}")
                row.append(None if size == -1 else body[offset:offset + size].decode())
                offset += max(0, size)
            if offset != len(body):
                raise RuntimeError("unexpected bytes at the end of a row")
            rows.append(row)
        if kind == b"C":
            if not body.endswith(b"\0") or b"\0" in body[:-1]:
                raise RuntimeError(f"invalid command tag {body!r}")
            tags.append(body[:-1].decode())
        if kind == b"Z":
            if body != b"I" or len(tags) != 1 or (expected_tag is not None and tags != [expected_tag]):
                raise RuntimeError(f"{sql}: expected {expected_tag}, got {tags}, status {body!r}")
            if expected_rows is not None and rows != expected_rows:
                first = next((i for i, (a, b) in enumerate(zip(expected_rows, rows)) if a != b),
                             min(len(expected_rows), len(rows)))
                raise RuntimeError(f"{sql}: mismatch at row {first + 1}, "
                                   f"expected {expected_rows[first:first + 1]}, got {rows[first:first + 1]}")
            return


def run_worker(sock, worker, duration, rate):
    # Grow a small working set, then evict the oldest row. Every UPDATE and
    # DELETE must match a successful insert, even after wrapping the window.
    live = {}
    inserted = updated = deleted = reads = 0
    started = time.monotonic()
    deadline = started + duration
    operations = 0
    while time.monotonic() < deadline:
        if rate:
            delay = min(started + operations / rate, deadline) - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            if time.monotonic() >= deadline:
                break
        kind = operations % 4
        seq = operations // 4 + 1
        if kind == 0:
            if seq >= 10_000_000:
                raise RuntimeError("worker key range exhausted")
            key = worker * 10_000_000 + seq
            payload = f"p-{worker}-{seq}"
            simple_query(sock, f"INSERT INTO soak_t VALUES ({key},{worker},{seq},'{payload}')",
                         "INSERT 0 1", [])
            live[seq] = [str(key), str(worker), str(seq), payload]
            inserted += 1
        elif kind == 2:
            payload = f"u-{worker}-{seq}"
            simple_query(sock, f"UPDATE soak_t SET payload = '{payload}' "
                         f"WHERE worker = {worker} AND seq = {seq}", "UPDATE 1", [])
            live[seq][3] = payload
            updated += 1
        elif kind == 3 and (seq % 2 == 0 or len(live) > 64):
            oldest = next(iter(live))
            simple_query(sock, f"DELETE FROM soak_t WHERE worker = {worker} AND seq = {oldest}",
                         "DELETE 1", [])
            del live[oldest]
            deleted += 1
        else:
            simple_query(sock, f"SELECT id,worker,seq,payload FROM soak_t WHERE worker = {worker} "
                         "ORDER BY seq", f"SELECT {len(live)}", list(live.values()))
            reads += 1
        operations += 1
    return dict(worker=worker, ops=operations, errors=0, rows=inserted, reads=reads,
                updates=updated, deletes=deleted, live=list(live.values()))


def verify_workers(sock, directory, clients):
    expected = []
    totals = dict(ops=0, rows=0, reads=0, updates=0, deletes=0)
    for worker in range(1, clients + 1):
        result = json.loads((directory / f"client_{worker}.json").read_text())
        if result["worker"] != worker or result["errors"]:
            raise RuntimeError(f"bad summary for worker {worker}")
        for key in totals:
            if result[key] <= 0:
                raise RuntimeError(f"worker {worker} had no {key}, increase the duration")
            totals[key] += result[key]
        # Derive the exact contents independently from the number of
        # acknowledged operations, including a partially finished cycle.
        ops = result["ops"]
        cycles = ops // 4
        inserted, updated = (ops + 3) // 4, (ops + 1) // 4
        deleted = max(cycles // 2, cycles - 64)
        reads = ops - inserted - updated - deleted
        if (result["rows"], result["updates"], result["deletes"], result["reads"]) != (
                inserted, updated, deleted, reads):
            raise RuntimeError(f"inconsistent operation counts for worker {worker}")
        live = [[str(worker * 10_000_000 + seq), str(worker), str(seq),
                 f"{'u' if seq <= updated else 'p'}-{worker}-{seq}"]
                for seq in range(deleted + 1, inserted + 1)]
        if result["live"] != live:
            raise RuntimeError(f"inconsistent live rows for worker {worker}")
        expected.extend(live)
    simple_query(sock, "SELECT id,worker,seq,payload FROM soak_t ORDER BY worker,seq",
                 f"SELECT {len(expected)}", expected)
    print(f"[soak] matched {len(expected)} rows across {clients} workers, {totals}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--user", default="admin")
    ap.add_argument("--pass", dest="password", default="admin")
    ap.add_argument("--db", default="soakdb")
    ap.add_argument("--worker", type=int, default=1)
    ap.add_argument("--duration", type=int, default=0)
    ap.add_argument("--rate", type=float, default=0.0, help="max ops/sec per worker (0 = unlimited)")
    ap.add_argument("--bootstrap-sql", help="run these statements before loading")
    ap.add_argument("--verify-dir", type=Path)
    ap.add_argument("--clients", type=int)
    ap.add_argument("--checkpoint", action="store_true")
    args = ap.parse_args()
    if args.worker < 1 or args.duration < 0 or not math.isfinite(args.rate) or args.rate < 0:
        ap.error("invalid worker, duration or rate")
    if args.verify_dir and (not args.clients or args.clients < 1):
        ap.error("--verify-dir needs a positive --clients count")
    if not (args.duration or args.bootstrap_sql or args.verify_dir or args.checkpoint):
        ap.error("provide a duration or a setup/verification task")
    with connect(args.host, args.port, args.user, args.password, args.db) as sock:
        if args.bootstrap_sql and args.worker == 1:
            for sql in args.bootstrap_sql.split(";"):
                if sql.strip():
                    simple_query(sock, sql.strip())
        if args.duration:
            print(json.dumps(run_worker(sock, args.worker, args.duration, args.rate)))
        if args.verify_dir:
            verify_workers(sock, args.verify_dir, args.clients)
        if args.checkpoint:
            simple_query(sock, "CHECKPOINT", "CHECKPOINT", [])
        send_packet(sock, b"X\0\0\0\4")


if __name__ == "__main__":
    main()
