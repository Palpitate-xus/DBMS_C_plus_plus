#!/usr/bin/env python3
"""Overlapping parent/child writes, key changes and real statement rollback."""
from pathlib import Path
import os
import select
import socket

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


def peer_socket(review):
    if review.server:
        sock = socket.create_connection(("127.0.0.1", review.server["port"]), timeout=10)
        review.client.startup(sock, "alice", "info")
    else:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=10)
        review.client.startup_reference(sock, user, database, password)
    return sock


def reject(w, sql, state="23503", ready=b"I"):
    w.query(sql, state=state, ready=ready, tag=None)


def wait_then(owner, peer, sql, finish, *, tag=None, state=None):
    peer.sock.sendall(peer.packet(b"Q", sql.encode() + b"\0"))
    assert not select.select([peer.sock], [], [], 0.15)[0], sql
    owner.command(finish, finish)
    peer.check(sql, peer.client.read_until_ready(peer.sock), tag=tag, state=state)


def concurrent_keys(w, peer):
    w.command("CREATE TABLE parent_fk(id integer PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE child_fk(id integer PRIMARY KEY, v integer REFERENCES parent_fk(id))",
              "CREATE TABLE")
    w.command("CREATE INDEX child_by_v ON child_fk(v)", "CREATE INDEX")
    w.command("INSERT INTO parent_fk VALUES(1),(2),(3),(4),(5),(6),(7),(8),(9)", "INSERT 0 9")
    peer.command("SET lock_timeout='250ms'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO child_fk VALUES (10,1),(20,2)", "INSERT 0 2", b"T")
    reject(peer, "DELETE FROM parent_fk WHERE id=1", "55P03")
    reject(peer, "UPDATE parent_fk SET id=11 WHERE id=2", "55P03")
    peer.command("DELETE FROM parent_fk WHERE id=5", "DELETE 1")
    w.command("COMMIT", "COMMIT")
    reject(peer, "DELETE FROM parent_fk WHERE id=1")
    reject(peer, "UPDATE parent_fk SET id=11 WHERE id=2")

    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM parent_fk WHERE id=3", "DELETE 1", b"T")
    w.command("UPDATE parent_fk SET id=12 WHERE id=4", "UPDATE 1", b"T")
    reject(peer, "INSERT INTO child_fk VALUES (30,3)", "55P03")
    reject(peer, "UPDATE child_fk SET v=4 WHERE id=20", "55P03")
    w.command("COMMIT", "COMMIT")
    reject(peer, "INSERT INTO child_fk VALUES (30,3)")
    reject(peer, "UPDATE child_fk SET v=4 WHERE id=20")

    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("UPDATE child_fk SET v=6 WHERE id=10", "UPDATE 1", b"T")
    wait_then(w, peer, "DELETE FROM parent_fk WHERE id=6", "COMMIT", state="23503")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO child_fk VALUES(30,7)", "INSERT 0 1", b"T")
    wait_then(w, peer, "UPDATE parent_fk SET id=17 WHERE id=7", "ROLLBACK", tag="UPDATE 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM parent_fk WHERE id=8", "DELETE 1", b"T")
    wait_then(w, peer, "INSERT INTO child_fk VALUES(40,8)", "ROLLBACK", tag="INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM parent_fk WHERE id=9", "DELETE 1", b"T")
    wait_then(w, peer, "INSERT INTO child_fk VALUES(50,9)", "COMMIT", state="23503")
    peer.command("RESET lock_timeout", "RESET")


def check_rows(w):
    w.query("SELECT id FROM parent_fk ORDER BY id", rows=[(x,) for x in ("1","2","6","8","12","17")],
            fields=[("id", 23)], tag="SELECT 6")
    w.query("SELECT id,v FROM child_fk ORDER BY id", rows=[("10","6"),("20","2"),("40","8")],
            fields=[("id", 23),("v", 23)], tag="SELECT 3")


def damaged_definition(w, root):
    path = Path(root) / "info" / "child_fk.stc"
    before = path.stat()
    image = path.read_bytes()
    # Warm the dependency cache, then replace the file with one that has
    # identical length and mtime. A missing definition must not mean no FK.
    reject(w, "DELETE FROM parent_fk WHERE id=6")
    scratch = path.with_suffix(".replacement")
    try:
        scratch.write_bytes(bytes(len(image)))
        os.utime(scratch, ns=(before.st_atime_ns, before.st_mtime_ns))
        scratch.replace(path)
        reject(w, "DELETE FROM parent_fk WHERE id=6", "XX001")
        reject(w, "UPDATE parent_fk SET id=13 WHERE id=2", "XX001")
        path.rename(scratch)
        reject(w, "DELETE FROM parent_fk WHERE id=6", "XX001")
    finally:
        scratch.write_bytes(image)
        scratch.replace(path)
    check_rows(w)
    reject(w, "DELETE FROM parent_fk WHERE id=6")


def main():
    review = Review("incoming_fk")
    try:
        w = Wire(review.client, review.sock)
        with peer_socket(review) as sock:
            concurrent_keys(w, Wire(review.client, sock))
        check_rows(w)
        if review.server:
            damaged_definition(w, review.server["dir"])
            runner.restart_ours_after_crash(review.server, review.client)
            w = Wire(review.client, review.server["sock"])
            check_rows(w)
            reject(w, "UPDATE parent_fk SET id=13 WHERE id=2")
    finally:
        review.close()


if __name__ == "__main__":
    main()
