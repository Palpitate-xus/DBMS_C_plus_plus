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


def oid_after_wait(w, peer):
    # Both representations must lock the same logical key. A waiter must
    # check visibility again after the transaction holding that key ends.
    w.command("CREATE TABLE oid_parent(k oid PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE oid_child(v int REFERENCES oid_parent(k))", "CREATE TABLE")
    w.command("INSERT INTO oid_parent VALUES ('4294967295'),('4294967294'),(1)", "INSERT 0 3")
    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO oid_child VALUES (-1)", "INSERT 0 1", b"T")
    peer.command("DELETE FROM oid_parent WHERE k=1", "DELETE 1")
    wait_then(w, peer, "DELETE FROM oid_parent WHERE k='4294967295'", "COMMIT", state="23503")
    for finish in ("ROLLBACK", "COMMIT"):
        w.command("BEGIN", "BEGIN", b"T")
        w.command("DELETE FROM oid_parent WHERE k='4294967294'", "DELETE 1", b"T")
        if finish == "ROLLBACK":
            wait_then(w, peer, "UPDATE oid_child SET v=-2", finish, tag="UPDATE 1")
            peer.command("UPDATE oid_child SET v=-1", "UPDATE 1")
        else:
            wait_then(w, peer, "UPDATE oid_child SET v=-2", finish, state="23503")
    peer.command("RESET lock_timeout", "RESET")
    w.query("SELECT v FROM oid_child", rows=[("-1",)], fields=[("v", 23)])
    w.query("SELECT k FROM oid_parent", rows=[("4294967295",)], fields=[("k", 26)])


def actions_after_wait(w, peer):
    # The child is not visible when the parent command starts. Its commit
    # or rollback while the parent is waiting determines the action.
    peer.command("SET lock_timeout='5s'", "SET")
    for i, (action, change, finish, state, child_rows) in enumerate((
        ("CASCADE", "DELETE", "COMMIT", None, []),
        ("SET NULL", "DELETE", "COMMIT", None, [("10", None)]),
        ("CASCADE", "UPDATE", "COMMIT", None, [("10", "3")]),
        ("SET NULL", "UPDATE", "COMMIT", None, [("10", None)]),
        ("RESTRICT", "DELETE", "COMMIT", "23001", [("10", "1")]),
        ("RESTRICT", "UPDATE", "COMMIT", "23001", [("10", "1")]),
        ("NO ACTION", "DELETE", "COMMIT", "23503", [("10", "1")]),
        ("NO ACTION", "DELETE", "ROLLBACK", None, []),
    )):
        parent, child = f"wait_parent_{i}", f"wait_child_{i}"
        w.command(f"CREATE TABLE {parent}(id int PRIMARY KEY)", "CREATE TABLE")
        w.command(f"CREATE TABLE {child}(id int PRIMARY KEY, v int REFERENCES {parent}(id) "
                  f"ON DELETE {action} ON UPDATE {action})", "CREATE TABLE")
        w.command(f"INSERT INTO {parent} VALUES(1),(2)", "INSERT 0 2")
        w.command("BEGIN", "BEGIN", b"T")
        w.command(f"INSERT INTO {child} VALUES(10,1)", "INSERT 0 1", b"T")
        sql = (f"DELETE FROM {parent} WHERE id=1" if change == "DELETE" else
               f"UPDATE {parent} SET id=3 WHERE id=1")
        wait_then(w, peer, sql, finish, tag=None if state else change + " 1", state=state)
        parent_rows = [("1",), ("2",)] if state else [("2",)]
        if not state and change == "UPDATE":
            parent_rows.append(("3",))
        w.query(f"SELECT id FROM {parent} ORDER BY id", rows=parent_rows,
                tag=f"SELECT {len(parent_rows)}", fields=[("id", 23)])
        w.query(f"SELECT id,v FROM {child}", rows=child_rows, tag=f"SELECT {len(child_rows)}",
                fields=[("id", 23), ("v", 23)])
        if state:
            peer.command("BEGIN", "BEGIN", b"T")
            peer.command("SAVEPOINT attempt", "SAVEPOINT", b"T")
            reject(peer, sql, state, b"E")
            peer.command("ROLLBACK TO attempt", "ROLLBACK", b"T")
            peer.command(f"DELETE FROM {child} WHERE id=10", "DELETE 1", b"T")
            peer.command(sql, change + " 1", b"T")
            peer.command("ROLLBACK", "ROLLBACK")
    peer.command("RESET lock_timeout", "RESET")


def composite_after_wait(w, peer):
    w.command("CREATE TABLE wait_pair(a int,b int,PRIMARY KEY(a,b))", "CREATE TABLE")
    w.command("CREATE TABLE wait_ref(id int PRIMARY KEY,x int,y int,"
              "FOREIGN KEY(x,y) REFERENCES wait_pair(b,a))", "CREATE TABLE")
    w.command("CREATE INDEX reverse_pair ON wait_ref(y,x)", "CREATE INDEX")
    w.command("INSERT INTO wait_pair VALUES(7,1),(7,2),(7,3)", "INSERT 0 3")
    peer.command("SET lock_timeout='5s'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO wait_ref VALUES(1,1,7)", "INSERT 0 1", b"T")
    wait_then(w, peer, "DELETE FROM wait_pair WHERE b=1", "COMMIT", state="23503")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO wait_ref VALUES(2,2,7)", "INSERT 0 1", b"T")
    wait_then(w, peer, "UPDATE wait_pair SET a=8 WHERE b=2", "ROLLBACK", tag="UPDATE 1")
    peer.command("RESET lock_timeout", "RESET")
    w.query("SELECT a,b FROM wait_pair ORDER BY b",
            rows=[("7", "1"), ("8", "2"), ("7", "3")], tag="SELECT 3")
    w.query("SELECT x,y FROM wait_ref", rows=[("1", "7")])


def check_rows(w):
    w.query("SELECT id FROM parent_fk ORDER BY id", rows=[(x,) for x in ("1", "2", "6", "8", "12", "17")],
            fields=[("id", 23)], tag="SELECT 6")
    w.query("SELECT id,v FROM child_fk ORDER BY id", rows=[("10", "6"), ("20", "2"), ("40", "8")],
            fields=[("id", 23), ("v", 23)], tag="SELECT 3")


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


def prepared_keys(w, restart):
    # A conversion error at PREPARE must undo the write, leave the
    # connection idle and release the transaction name for reuse.
    w.command("CREATE TABLE wide_child(v bigint REFERENCES oid_parent(k) "
              "DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO wide_child VALUES (-1)", "INSERT 0 1", b"T")
    reject(w, "PREPARE TRANSACTION 'wide_reference'", "22003")
    w.query("SELECT count(*) FROM wide_child", rows=[("0",)])
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO wide_child VALUES (4294967295)", "INSERT 0 1", b"T")
    w.command("PREPARE TRANSACTION 'wide_reference'", "PREPARE TRANSACTION")
    w.command("CREATE TABLE prepare_parent(id int PRIMARY KEY)", "CREATE TABLE")
    w.command("CREATE TABLE prepare_child(id int PRIMARY KEY, v int REFERENCES prepare_parent(id))",
              "CREATE TABLE")
    w.command("INSERT INTO prepare_parent VALUES(1),(2),(3)", "INSERT 0 3")
    w.command("SET lock_timeout='300ms'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO prepare_child VALUES(1,1)", "INSERT 0 1", b"T")
    w.command("PREPARE TRANSACTION 'child_reference'", "PREPARE TRANSACTION")
    reject(w, "DELETE FROM prepare_parent WHERE id=1", "55P03")
    w = restart()
    w.command("SET lock_timeout='300ms'", "SET")
    reject(w, "UPDATE prepare_parent SET id=11 WHERE id=1", "55P03")
    w.command("COMMIT PREPARED 'wide_reference'", "COMMIT PREPARED")
    w.query("SELECT v FROM wide_child", rows=[("4294967295",)], fields=[("v", 20)])
    w.command("COMMIT PREPARED 'child_reference'", "COMMIT PREPARED")
    reject(w, "DELETE FROM prepare_parent WHERE id=1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("DELETE FROM prepare_parent WHERE id=2", "DELETE 1", b"T")
    w.command("PREPARE TRANSACTION 'parent_delete'", "PREPARE TRANSACTION")
    reject(w, "INSERT INTO prepare_child VALUES(2,2)", "55P03")
    w = restart()
    w.command("SET lock_timeout='300ms'", "SET")
    reject(w, "INSERT INTO prepare_child VALUES(2,2)", "55P03")
    w.command("ROLLBACK PREPARED 'parent_delete'", "ROLLBACK PREPARED")
    w.command("INSERT INTO prepare_child VALUES(2,2)", "INSERT 0 1")
    w.query("SELECT * FROM prepare_parent ORDER BY id", rows=[("1",), ("2",), ("3",)],
            tag="SELECT 3", fields=[("id", 23)])
    w.query("SELECT * FROM prepare_child ORDER BY id", rows=[("1", "1"), ("2", "2")],
            tag="SELECT 2", fields=[("id", 23), ("v", 23)])


def main():
    review = Review("incoming_fk")
    try:
        w = Wire(review.client, review.sock)
        with peer_socket(review) as sock:
            peer = Wire(review.client, sock)
            concurrent_keys(w, peer)
            oid_after_wait(w, peer)
            actions_after_wait(w, peer)
            composite_after_wait(w, peer)
        check_rows(w)
        if review.server:
            damaged_definition(w, review.server["dir"])
            def restart():
                runner.restart_ours_after_crash(review.server, review.client)
                return Wire(review.client, review.server["sock"])

            w = restart()
            check_rows(w)
            reject(w, "UPDATE parent_fk SET id=13 WHERE id=2")
            prepared_keys(w, restart)
    finally:
        review.close()


if __name__ == "__main__":
    main()
