#!/usr/bin/env python3
"""Named ON CONFLICT arbiters, diagnostics, and wire recovery."""

import importlib.util
from functools import partial
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import time

from unique_update_batch_protocol_e2e_test import check_query, check_reply


def check_ignore_arbiter(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    check("CREATE TABLE oc_priority(id int PRIMARY KEY,k int DEFAULT 10 UNIQUE,"
          "v int DEFAULT 1 CHECK(v>0))", "CREATE TABLE")
    check("INSERT INTO oc_priority VALUES(1,10,1),(2,20,2)", "INSERT 0 2")

    # The explicit arbiter can suppress a proposed insert that would also
    # duplicate an unrelated key. Without an arbiter match, the other key
    # must still fail, including after an earlier successful input row.
    check("INSERT INTO oc_priority VALUES(2,10,1) ON CONFLICT(k) DO NOTHING RETURNING id",
          "INSERT 0 0")
    check("INSERT INTO oc_priority VALUES(3,30,1),(2,31,1) ON CONFLICT(k) DO NOTHING",
          state="23505")
    check("INSERT INTO oc_priority VALUES(3,10,0) ON CONFLICT(k) DO NOTHING", state="23514")
    check("INSERT INTO oc_priority DEFAULT VALUES ON CONFLICT(k) DO NOTHING", state="23502")
    check("SELECT id,k FROM oc_priority ORDER BY id", "SELECT 2", (("1", "10"), ("2", "20")))

    check("CREATE TABLE oc_default(id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
          "k int DEFAULT 5 UNIQUE)", "CREATE TABLE")
    check("INSERT INTO oc_default DEFAULT VALUES ON CONFLICT(k) DO NOTHING RETURNING id",
          "INSERT 0 1", (("1",),))
    check("INSERT INTO oc_default DEFAULT VALUES ON CONFLICT(k) DO NOTHING RETURNING id",
          "INSERT 0 0")
    check("INSERT INTO oc_default(k) VALUES(6) RETURNING id", "INSERT 0 1", (("3",),))

    check("CREATE TABLE oc_delayed(k int CONSTRAINT k_delayed UNIQUE DEFERRABLE)", "CREATE TABLE")
    check("INSERT INTO oc_delayed VALUES(NULL) ON CONFLICT ON CONSTRAINT k_delayed DO NOTHING",
          state="55000")
    check("INSERT INTO oc_delayed VALUES(2) ON CONFLICT(k) DO NOTHING", state="55000")

    check("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", ready=b"T")
    check("INSERT INTO oc_priority VALUES(3,30,1),(4,30,1),(5,NULL,1),(6,NULL,1) "
          "ON CONFLICT(k) DO NOTHING RETURNING id", "INSERT 0 3", (("3",), ("5",), ("6",)), ready=b"T")
    check("ROLLBACK", "ROLLBACK")


def check_ignore_arbiter_permissions(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    check("CREATE TABLE oc_acl(id int PRIMARY KEY,k int, visible boolean, CONSTRAINT oc_acl_k UNIQUE(k))",
          "CREATE TABLE")
    check("INSERT INTO oc_acl VALUES(1,10,false)", "INSERT 0 1")
    check("CREATE ROLE oc_writer", "CREATE ROLE")
    check("GRANT INSERT ON oc_acl TO oc_writer", "GRANT")
    check("ALTER TABLE oc_acl ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    check("CREATE POLICY oc_insert ON oc_acl FOR INSERT WITH CHECK(true)", "CREATE POLICY")
    check("CREATE POLICY oc_read ON oc_acl FOR SELECT USING(visible)", "CREATE POLICY")
    check("SET ROLE oc_writer", "SET")
    target = "INSERT INTO oc_acl VALUES(2,10,true) ON CONFLICT ON CONSTRAINT oc_acl_k DO NOTHING"
    check(target, state="42501")
    check("RESET ROLE", "RESET")
    check("GRANT SELECT(k) ON oc_acl TO oc_writer", "GRANT")
    check("SET ROLE oc_writer", "SET")
    check(target, "INSERT 0 0")
    check("INSERT INTO oc_acl VALUES(2,10,false) ON CONFLICT(k) DO NOTHING", state="42501")
    check("INSERT INTO oc_acl VALUES(2,20,false) ON CONFLICT(k) DO NOTHING", state="42501")
    check("INSERT INTO oc_acl VALUES(2,20,true) ON CONFLICT(k) DO NOTHING", "INSERT 0 1")
    check("RESET ROLE", "RESET")


def check_ignored_trigger_locks(client, runner, writer_sock, peer_sock):
    writer = partial(check_query, client, runner, writer_sock)
    peer = partial(check_query, client, runner, peer_sock)
    writer('CREATE TABLE skip_locks(id int PRIMARY KEY,k int UNIQUE)', 'CREATE TABLE')
    writer('CREATE TABLE skip_marks(id int PRIMARY KEY,n int)', 'CREATE TABLE')
    writer('INSERT INTO skip_locks VALUES(1,10),(2,20)', 'INSERT 0 2')
    writer('INSERT INTO skip_marks VALUES(1,0),(2,0)', 'INSERT 0 2')
    action = 'UPDATE skip_marks SET n=n+1 WHERE id=1'
    writer('CREATE TRIGGER mark_skipped BEFORE INSERT ON skip_locks FOR EACH ROW '+action, 'CREATE TRIGGER')
    peer("SET lock_timeout='300ms'", 'SET')
    writer('BEGIN','BEGIN',ready=b'T')
    writer('UPDATE skip_marks SET n=4 WHERE id=2','UPDATE 1',ready=b'T')
    writer('INSERT INTO skip_locks VALUES(3,10) ON CONFLICT(k) DO NOTHING RETURNING id',
           'INSERT 0 0',ready=b'T')
    for i in (1,2):
        peer(f'UPDATE skip_marks SET n=9 WHERE id={i}',state='55P03')
    peer('DELETE FROM skip_locks WHERE id=1', 'DELETE 1')
    peer('UPDATE skip_locks SET k=10 WHERE id=2', 'UPDATE 1')
    writer('COMMIT','COMMIT')
    peer('SELECT id,n FROM skip_marks ORDER BY id','SELECT 2',(('1','1'),('2','4')))
    peer('SELECT id,k FROM skip_locks','SELECT 1',(('2','10'),))


def check_concurrent_ignore_arbiter(client, runner, writer_sock, reader_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    reader("SET lock_timeout='4s'", "SET")

    cases = (
        ("oc_column", "k int UNIQUE,j int", None, "(k)"),
        ("oc_named", "k int,j int,CONSTRAINT oc_pair UNIQUE(k,j)", None, "ON CONSTRAINT oc_pair"),
        ("oc_index", "k int,j int", "CREATE UNIQUE INDEX oc_k ON oc_index(k,j)", "(j,k)"),
    )
    for table, declaration, index, arbiter in cases:
        writer(f"CREATE TABLE {table}(id int PRIMARY KEY,{declaration})", "CREATE TABLE")
        if index:
            writer(index, "CREATE INDEX")
        for isolation, decision, extended in (
            ("READ COMMITTED", "COMMIT", False),
            ("READ COMMITTED", "ROLLBACK", False),
            ("REPEATABLE READ", "COMMIT", True),
            ("SERIALIZABLE", "COMMIT", False),
        ):
            writer(f"TRUNCATE {table}", "TRUNCATE TABLE")
            reader(f"BEGIN ISOLATION LEVEL {isolation}", "BEGIN", ready=b"T")
            reader(f"SELECT count(*) FROM {table}", "SELECT 1", (("0",),), ready=b"T")
            writer("BEGIN", "BEGIN", ready=b"T")
            writer(f"INSERT INTO {table} VALUES(1,10,20)", "INSERT 0 1", ready=b"T")

            tail = f" ON CONFLICT {arbiter} DO NOTHING RETURNING id"
            if extended:
                sql = f"INSERT INTO {table} VALUES(2,$1,20)" + tail
                parse = b"\0" + sql.encode() + b"\0" + struct.pack("!HI", 1, 23)
                # One binary int4 parameter and binary RETURNING format.
                bind = b"\0\0" + struct.pack("!HHHiIHH", 1, 1, 1, 4, 10, 1, 1)
                reader_sock.sendall(client.typed(b"P", parse) + client.typed(b"B", bind) + client.typed(b"H"))
                assert [client.read_message(reader_sock)[0] for _ in range(2)] == [b"1", b"2"], sql
                reader_sock.sendall(client.typed(b"E", b"\0" + struct.pack("!I", 0)) + client.typed(b"S"))
            else:
                sql = f"INSERT INTO {table} VALUES(2,10,20)" + tail
                reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))

            if select.select([reader_sock], [], [], 0.12)[0]:
                raise AssertionError((sql, isolation, decision, client.read_message(reader_sock)))
            writer(decision, decision)
            messages = client.read_until_ready(reader_sock)
            if decision == "ROLLBACK":
                check_reply(runner, sql, messages, "INSERT 0 1", (("2",),), ready=b"T")
                reader("COMMIT", "COMMIT")
            elif isolation == "READ COMMITTED":
                check_reply(runner, sql, messages, "INSERT 0 0", ready=b"T")
                reader("COMMIT", "COMMIT")
            else:
                check_reply(runner, sql, messages, state="40001", ready=b"E")
                reader("ROLLBACK", "ROLLBACK")
            expected = "2" if decision == "ROLLBACK" else "1"
            writer(f"SELECT id FROM {table}", "SELECT 1", ((expected,),))

    # Skipping does not reserve this number until the end of the reader's
    # transaction. After deleting the old row, the writer can immediately reuse it.
    writer("SET lock_timeout='300ms'", "SET")
    reader("BEGIN", "BEGIN", ready=b"T")
    reader("INSERT INTO oc_column VALUES(2,10,20) ON CONFLICT(k) DO NOTHING", "INSERT 0 0", ready=b"T")
    writer("DELETE FROM oc_column WHERE id=1", "DELETE 1")
    writer("INSERT INTO oc_column VALUES(3,10,20)", "INSERT 0 1")
    reader("COMMIT", "COMMIT")

    reader("BEGIN", "BEGIN", ready=b"T")
    reader("INSERT INTO oc_column VALUES(4,40,20)", "INSERT 0 1", ready=b"T")
    reader("INSERT INTO oc_column VALUES(5,40,20) ON CONFLICT(k) DO NOTHING", "INSERT 0 0", ready=b"T")
    writer("INSERT INTO oc_column VALUES(6,40,20)", state="55P03")
    reader("ROLLBACK", "ROLLBACK")
    writer("INSERT INTO oc_column VALUES(6,40,20)", "INSERT 0 1")

    # The conflict needs a current view of this one key. A separate read in
    # RETURNING must still observe the snapshot from the start of the command.
    writer("TRUNCATE oc_column", "TRUNCATE TABLE")
    writer("BEGIN", "BEGIN", ready=b"T")
    writer("INSERT INTO oc_column VALUES(1,10,20)", "INSERT 0 1", ready=b"T")
    sql = ("INSERT INTO oc_column VALUES(2,10,20),(3,11,20) ON CONFLICT(k) DO NOTHING "
           "RETURNING id,(SELECT count(*) FROM oc_column WHERE id=1) AS seen")
    reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
    assert not select.select([reader_sock], [], [], 0.12)[0], sql
    writer("COMMIT", "COMMIT")
    check_reply(runner, sql, client.read_until_ready(reader_sock), "INSERT 0 1", (("3", "0"),))
    reader("SELECT id,k FROM oc_column ORDER BY id", "SELECT 2", (("1", "10"), ("3", "11")))


def check_repeated_conflict_update(client, runner, sock):
    query = partial(check_query, client, runner, sock)
    query("CREATE TABLE oc_update_once(id int PRIMARY KEY,k int UNIQUE,n int)", "CREATE TABLE")
    query("INSERT INTO oc_update_once VALUES(1,10,7)", "INSERT 0 1")
    query("BEGIN", "BEGIN", ready=b"T")
    query("INSERT INTO oc_update_once VALUES(9,99,99)", "INSERT 0 1", ready=b"T")
    query("SAVEPOINT prior_update", "SAVEPOINT", ready=b"T")
    sql = "INSERT INTO oc_update_once VALUES(2,10,8),(3,10,9) ON CONFLICT(k) DO UPDATE SET n=excluded.n"
    query(sql + " WHERE excluded.n=8 RETURNING n", state="21000", ready=b"E")
    query("ROLLBACK TO SAVEPOINT prior_update", "ROLLBACK", ready=b"T")
    query("SELECT id,n FROM oc_update_once ORDER BY id", "SELECT 2", (("1", "7"), ("9", "99")), ready=b"T")
    query(sql + " WHERE excluded.n=9 RETURNING n", "INSERT 0 1", (("9",),), ready=b"T")
    query("COMMIT", "COMMIT")
    query("INSERT INTO oc_update_once VALUES(4,40,40),(4,41,41) ON CONFLICT(id) DO UPDATE SET n=excluded.n",
          state="21000")
    query("SELECT id,n FROM oc_update_once ORDER BY id", "SELECT 2", (("1", "9"), ("9", "99")))


def check_insert_select_rollback(client, runner, sock):
    query = partial(check_query, client, runner, sock)
    query("CREATE TABLE oc_import_parent(k int PRIMARY KEY)", "CREATE TABLE")
    query("INSERT INTO oc_import_parent VALUES(1),(2)", "INSERT 0 2")
    query("CREATE TABLE oc_import(id int PRIMARY KEY,k int NOT NULL UNIQUE,n int NOT NULL,"
          "parent int REFERENCES oc_import_parent(k))", "CREATE TABLE")
    query("CREATE TABLE oc_import_source(id int PRIMARY KEY,k int,n int,parent int)", "CREATE TABLE")
    query("INSERT INTO oc_import VALUES(1,10,7,1)", "INSERT 0 1")
    query("INSERT INTO oc_import_source VALUES(2,10,8,1),(3,11,9,2),(4,12,3,99)", "INSERT 0 3")

    statement = "INSERT INTO oc_import SELECT id,k,n,parent FROM oc_import_source ORDER BY id ON CONFLICT(k) "
    readback = "SELECT id,k,n,parent FROM oc_import ORDER BY id"
    original = ("1", "10", "7", "1")
    for action in ("DO NOTHING", "DO UPDATE SET n=excluded.n"):
        query("BEGIN", "BEGIN", ready=b"T")
        query("INSERT INTO oc_import VALUES(9,99,99,2)", "INSERT 0 1", ready=b"T")
        query("SAVEPOINT before_import", "SAVEPOINT", ready=b"T")
        query(statement + action + " RETURNING id,n", state="23503", ready=b"E")
        query("ROLLBACK TO SAVEPOINT before_import", "ROLLBACK", ready=b"T")
        query(readback, "SELECT 2", (original, ("9", "99", "99", "2")), ready=b"T")
        query("ROLLBACK", "ROLLBACK")
        query(readback, "SELECT 1", (original,))

    query("DELETE FROM oc_import_source WHERE id=4", "DELETE 1")
    query(statement + "DO UPDATE SET n=excluded.n RETURNING id,n", "INSERT 0 2", (("1", "8"), ("3", "9")))
    query(readback, "SELECT 2", (("1", "10", "8", "1"), ("3", "11", "9", "2")))


def check_concurrent_conflict_update(client, runner, writer_sock, reader_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    writer("CREATE SEQUENCE oc_numbers", "CREATE SEQUENCE")
    writer("CREATE TABLE oc_current(id int PRIMARY KEY,k int UNIQUE,"
           "n int DEFAULT nextval('oc_numbers'))", "CREATE TABLE")
    writer("INSERT INTO oc_current VALUES(1,10,7)", "INSERT 0 1")

    def send_waiting(sql):
        reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        assert not select.select([reader_sock], [], [], 0.15)[0], sql

    reader("SET lock_timeout='3s'", "SET")
    writer("BEGIN", "BEGIN", ready=b"T")
    writer("UPDATE oc_current SET n=8 WHERE id=1", "UPDATE 1", ready=b"T")
    stable = ("INSERT INTO oc_current VALUES(2,10,9) ON CONFLICT(k) DO UPDATE SET n=excluded.n "
              "WHERE oc_current.n=8 RETURNING old.n,new.n")
    send_waiting(stable)
    writer("COMMIT", "COMMIT")
    check_reply(runner, stable, client.read_until_ready(reader_sock), "INSERT 0 1", (("8", "9"),))

    for isolation, state, sequence in (("REPEATABLE READ", "40001", "1"), ("READ COMMITTED", None, "2")):
        writer("UPDATE oc_current SET k=10 WHERE id=1", "UPDATE 1")
        reader(f"BEGIN ISOLATION LEVEL {isolation}", "BEGIN", ready=b"T")
        reader("SELECT id,k FROM oc_current", "SELECT 1", (("1", "10"),), ready=b"T")
        writer("BEGIN", "BEGIN", ready=b"T")
        writer("SELECT id FROM oc_current WHERE id=1 FOR UPDATE", "SELECT 1", (("1",),), ready=b"T")
        moved = ("INSERT INTO oc_current(id,k) VALUES(2,10) ON CONFLICT(k) DO UPDATE SET n=excluded.n "
                 "RETURNING old.id,new.id,new.n")
        send_waiting(moved)
        writer("UPDATE oc_current SET k=20 WHERE id=1", "UPDATE 1", ready=b"T")
        writer("COMMIT", "COMMIT")
        reply = client.read_until_ready(reader_sock)
        if state:
            check_reply(runner, moved, reply, state=state, ready=b"E")
            reader("ROLLBACK", "ROLLBACK")
        else:
            check_reply(runner, moved, reply, "INSERT 0 1", ((None, "2", sequence),), ready=b"T")
            reader("COMMIT", "COMMIT")
        reader("SELECT currval('oc_numbers')", "SELECT 1", ((sequence,),))
    reader("SELECT id,k,n FROM oc_current ORDER BY id", "SELECT 2",
           (("1", "20", "9"), ("2", "10", "2")))
    reader("RESET lock_timeout", "RESET")


def check_primary_key_reuse_waits(client, runner, writer_sock, reader_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    writer("CREATE TABLE oc_primary_wait(id bigint PRIMARY KEY,n int)", "CREATE TABLE")
    reader("SET lock_timeout='3s'", "SET")
    for decision in ("COMMIT", "ROLLBACK"):
        writer("TRUNCATE oc_primary_wait", "TRUNCATE TABLE")
        writer("INSERT INTO oc_primary_wait VALUES(10,7)", "INSERT 0 1")
        writer("BEGIN", "BEGIN", ready=b"T")
        writer("UPDATE oc_primary_wait SET id=20 WHERE id=10", "UPDATE 1", ready=b"T")
        sql = ("INSERT INTO oc_primary_wait VALUES(10,9) ON CONFLICT(id) "
               "DO UPDATE SET n=excluded.n RETURNING old.n,new.n")
        reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        assert not select.select([reader_sock], [], [], 0.15)[0], decision
        writer(decision, decision)
        old = None if decision == "COMMIT" else "7"
        check_reply(runner, sql, client.read_until_ready(reader_sock), "INSERT 0 1", ((old, "9"),))
        rows = (("10", "9"), ("20", "7")) if decision == "COMMIT" else (("10", "9"),)
        reader("SELECT id,n FROM oc_primary_wait ORDER BY id", f"SELECT {len(rows)}", rows)
    for decision in ("COMMIT", "ROLLBACK"):
        writer("TRUNCATE oc_primary_wait", "TRUNCATE TABLE")
        writer("INSERT INTO oc_primary_wait VALUES(10,7),(30,3)", "INSERT 0 2")
        writer("BEGIN", "BEGIN", ready=b"T")
        writer("UPDATE oc_primary_wait SET id=20 WHERE id=10", "UPDATE 1", ready=b"T")
        sql = "UPDATE oc_primary_wait SET id=10 WHERE id=30 RETURNING n"
        reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        assert not select.select([reader_sock], [], [], 0.15)[0], decision
        writer(decision, decision)
        reply = client.read_until_ready(reader_sock)
        if decision == "COMMIT":
            check_reply(runner, sql, reply, "UPDATE 1", (("3",),))
            rows = (("10", "3"), ("20", "7"))
        else:
            check_reply(runner, sql, reply, state="23505")
            rows = (("10", "7"), ("30", "3"))
        reader("SELECT id,n FROM oc_primary_wait ORDER BY id", "SELECT 2", rows)
    reader("RESET lock_timeout", "RESET")


def check_conflict_update_permissions(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    check("CREATE ROLE oc_current_writer", "CREATE ROLE")
    check("GRANT INSERT ON oc_current TO oc_current_writer", "GRANT")
    check("GRANT UPDATE ON oc_current TO oc_current_writer", "GRANT")
    check("GRANT SELECT(n) ON oc_current TO oc_current_writer", "GRANT")
    changed = "INSERT INTO oc_current VALUES(3,20,7) ON CONFLICT(k) DO UPDATE SET n=excluded.n RETURNING n"
    check("SET ROLE oc_current_writer", "SET")
    check(changed, state="42501")
    check("RESET ROLE", "RESET")
    check("GRANT SELECT(k) ON oc_current TO oc_current_writer", "GRANT")
    check("SET ROLE oc_current_writer", "SET")
    check(changed, "INSERT 0 1", (("7",),))
    check("RESET ROLE", "RESET")


def check_waiting_insert_keeps_definition(client, runner, writer_sock, reader_sock, ddl_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    ddl = partial(check_query, client, runner, ddl_sock)
    ddl("SET lock_timeout='300ms'", "SET")
    ddl("SET statement_timeout='2s'", "SET")
    writer("CREATE TABLE oc_waiting_ddl(id int PRIMARY KEY,k int UNIQUE)", "CREATE TABLE")
    writer("BEGIN", "BEGIN", ready=b"T")
    writer("INSERT INTO oc_waiting_ddl VALUES(1,10)", "INSERT 0 1", ready=b"T")
    reader("BEGIN", "BEGIN", ready=b"T")
    reader("INSERT INTO oc_waiting_ddl VALUES(4,40)", "INSERT 0 1", ready=b"T")
    sql = "INSERT INTO oc_waiting_ddl VALUES(2,10) ON CONFLICT(k) DO NOTHING RETURNING id"
    reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
    assert not select.select([reader_sock], [], [], 0.12)[0], sql

    alter = "ALTER TABLE oc_waiting_ddl ADD COLUMN job_state int DEFAULT 7"
    ddl(alter, state="55P03")
    writer("COMMIT", "COMMIT")
    check_reply(runner, sql, client.read_until_ready(reader_sock), "INSERT 0 0", ready=b"T")
    reader("COMMIT", "COMMIT")
    ddl(alter, "ALTER TABLE")
    ddl("SELECT id,k,job_state FROM oc_waiting_ddl ORDER BY id", "SELECT 2",
        (("1", "10", "7"), ("4", "40", "7")))


def check_ignore_arbiter_recovery(client, runner, server):
    def restart():
        server["process"].kill()
        assert server["process"].wait(timeout=10) == -signal.SIGKILL
        server["process"] = subprocess.Popen(
            [runner.DBMS_MAIN, "--data-dir", server["dir"], "--server", str(server["port"]), "--insecure"],
            cwd=server["dir"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 15
        while True:
            try:
                runner.reconnect_ours(server, client)
                return partial(check_query, client, runner, server["sock"])
            except OSError:
                assert server["process"].poll() is None and time.monotonic() < deadline
                time.sleep(0.05)

    check = partial(check_query, client, runner, server["sock"])
    check("CREATE TABLE oc_recovery(id int PRIMARY KEY,k int UNIQUE)", "CREATE TABLE")
    check("CHECKPOINT", "CHECKPOINT")
    sql = "INSERT INTO oc_recovery VALUES(2,10) ON CONFLICT(k) DO NOTHING RETURNING id"
    for decision in ("COMMIT PREPARED", "ROLLBACK PREPARED"):
        check("TRUNCATE oc_recovery", "TRUNCATE TABLE")
        check("BEGIN", "BEGIN", ready=b"T")
        check("INSERT INTO oc_recovery VALUES (1,10)", "INSERT 0 1", ready=b"T")
        check("PREPARE TRANSACTION 'oc_recovery_key'", "PREPARE TRANSACTION")
        check = restart()
        check("SELECT id FROM oc_recovery", "SELECT 0")
        check("SET lock_timeout='250ms'", "SET")
        check(sql, state="55P03")

        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as peer:
            client.startup(peer, "alice", "info")
            reader = partial(check_query, client, runner, peer)
            reader("SET lock_timeout='4s'", "SET")
            reader("BEGIN", "BEGIN", ready=b"T")
            reader("INSERT INTO oc_recovery VALUES(4,40)", "INSERT 0 1", ready=b"T")
            peer.sendall(client.typed(b"Q", sql.encode() + b"\0"))
            assert not select.select([peer], [], [], 0.12)[0], decision

            check(f"{decision} 'oc_recovery_key'", decision)
            reply = client.read_until_ready(peer)
            if decision == "COMMIT PREPARED":
                check_reply(runner, sql, reply, "INSERT 0 0", ready=b"T")
                stored_id = "1"
            else:
                check_reply(runner, sql, reply, "INSERT 0 1", (("2",),), ready=b"T")
                stored_id = "2"
            reader("COMMIT", "COMMIT")
        check = restart()
        check("SELECT id,k FROM oc_recovery ORDER BY id", "SELECT 2", ((stored_id, "10"), ("4", "40")))

    check("CREATE TABLE oc_prepared_pair(id int PRIMARY KEY,k int UNIQUE)", "CREATE TABLE")
    check("INSERT INTO oc_prepared_pair VALUES(1,10),(2,20)", "INSERT 0 2")
    check("BEGIN", "BEGIN", ready=b"T")
    check("UPDATE oc_prepared_pair SET k=11 WHERE id=1", "UPDATE 1", ready=b"T")
    check("PREPARE TRANSACTION 'oc_pair_a'", "PREPARE TRANSACTION")
    with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as peer:
        client.startup(peer, "alice", "info")
        reader = partial(check_query, client, runner, peer)
        reader("BEGIN", "BEGIN", ready=b"T")
        reader("UPDATE oc_prepared_pair SET k=21 WHERE id=2", "UPDATE 1", ready=b"T")
        reader("PREPARE TRANSACTION 'oc_pair_b'", "PREPARE TRANSACTION")
    check = restart()
    read_pair = "SELECT id,k FROM oc_prepared_pair ORDER BY id"
    check(read_pair, "SELECT 2", (("1", "10"), ("2", "20")))
    check("COMMIT PREPARED 'oc_pair_a'", "COMMIT PREPARED")
    check(read_pair, "SELECT 2", (("1", "11"), ("2", "20")))
    check("ROLLBACK PREPARED 'oc_pair_b'", "ROLLBACK PREPARED")
    check = restart()
    check(read_pair, "SELECT 2", (("1", "11"), ("2", "20")))


    check("CREATE TABLE oc_rollback_batch(id int PRIMARY KEY,k int UNIQUE,n int,pad text)", "CREATE TABLE")
    check("INSERT INTO oc_rollback_batch SELECT i,i,i,repeat('a',900) FROM generate_series(1,28) g(i)",
          "INSERT 0 28")
    check("CREATE INDEX oc_rollback_range ON oc_rollback_batch USING brin(n) WITH(pages_per_range=1)",
          "CREATE INDEX")
    check("CHECKPOINT", "CHECKPOINT")
    for prepared in (False, True):
        check("BEGIN", "BEGIN", ready=b"T")
        check("UPDATE oc_rollback_batch SET k=k+100,n=n+100,pad=repeat('b',901)", "UPDATE 28", ready=b"T")
        check("INSERT INTO oc_rollback_batch VALUES(50,50,50,'undo')", "INSERT 0 1", ready=b"T")
        if prepared:
            check("PREPARE TRANSACTION 'oc_rollback_batch'", "PREPARE TRANSACTION")
            check("ROLLBACK PREPARED 'oc_rollback_batch'", "ROLLBACK PREPARED")
        else:
            check("ROLLBACK", "ROLLBACK")
        check = restart()
        check("SELECT count(*),sum(k) FROM oc_rollback_batch", "SELECT 1", (("28", "406"),))
        check("SELECT id,k,length(pad) FROM oc_rollback_batch WHERE n>=27 ORDER BY id", "SELECT 2",
              (("27", "27", "900"), ("28", "28", "900")))
        check("INSERT INTO oc_rollback_batch VALUES(100,1,100,'duplicate')", state="23505")


def check_finished_prepared_metadata(client, runner, server):
    query = partial(check_query, client, runner, server["sock"])
    query("CREATE TABLE oc_finished_prepared(id int PRIMARY KEY)", "CREATE TABLE")
    name = "oc_finished_prepared"
    path = Path(server["dir"]) / "info" / ".prepared" / name
    prepare = f"PREPARE TRANSACTION '{name}'"
    for value, first in ((1, "COMMIT PREPARED"), (2, "ROLLBACK PREPARED")):
        query("BEGIN", "BEGIN", ready=b"T")
        query(f"INSERT INTO oc_finished_prepared VALUES({value})", "INSERT 0 1", ready=b"T")
        query(prepare, "PREPARE TRANSACTION")
        metadata = path.read_bytes()
        query(f"{first} '{name}'", first)
        assert not path.exists()

        # Simulate a file left by a failure after the transaction was durable.
        path.write_bytes(metadata)
        query(f"{first} '{name}'", state="42704")
        assert not path.exists()
        path.write_bytes(metadata)
        query("BEGIN", "BEGIN", ready=b"T")
        query(f"INSERT INTO oc_finished_prepared VALUES({value + 2})", "INSERT 0 1", ready=b"T")
        query(prepare, "PREPARE TRANSACTION")
        assert path.read_bytes() != metadata
        query(f"ROLLBACK PREPARED '{name}'", "ROLLBACK PREPARED")
    query("SELECT id FROM oc_finished_prepared", "SELECT 1", (("1",),))


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "on_conflict_constraint_pgdiff",
        root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def execute(sql):
        messages = client.simple_query(server["sock"], sql)
        return runner.decode_wire_result(messages, include_types=True)

    try:
        setup = [
            ("CREATE TABLE named_conflict_wire ("
             "id INT, tenant INT, code TEXT, payload TEXT, "
             "CONSTRAINT named_conflict_wire_pkey PRIMARY KEY (id), "
             "CONSTRAINT named_conflict_wire_code_key UNIQUE (tenant, code), "
             "CONSTRAINT named_conflict_wire_check CHECK (tenant > 0));"),
            ("INSERT INTO named_conflict_wire "
             "VALUES (1, 10, 'alpha', 'old');"),
        ]
        for sql in setup:
            rows, state, message, _, _, _ = execute(sql)
            assert state is None and rows == [], (sql, state, message, rows)

        rows, state, message, headers, tag, type_oids = execute(
            "INSERT INTO named_conflict_wire "
            "VALUES (2, 10, 'alpha', 'new') "
            "ON CONFLICT ON CONSTRAINT named_conflict_wire_code_key "
            "DO UPDATE SET payload = excluded.payload RETURNING id, payload;")
        assert state is None, message
        assert rows == [["1", "new"]], rows
        assert headers == ["id", "payload"], headers
        assert tag == "INSERT 0 1" and type_oids == [23, 25], (tag, type_oids)

        rows, state, message, _, _, _ = execute(
            "INSERT INTO named_conflict_wire "
            "VALUES (3, 30, 'gamma', 'bad') "
            "ON CONFLICT ON CONSTRAINT missing_constraint DO NOTHING;")
        assert rows == [] and state == "42704", (state, message, rows)

        rows, state, message, _, _, _ = execute(
            "INSERT INTO named_conflict_wire "
            "VALUES (4, 40, 'delta', 'bad') "
            "ON CONFLICT ON CONSTRAINT named_conflict_wire_check DO NOTHING;")
        assert rows == [] and state == "42809", (state, message, rows)

        rows, state, message, _, tag, type_oids = execute(
            "SELECT id, payload FROM named_conflict_wire ORDER BY id;")
        assert state is None, message
        assert rows == [["1", "new"]], rows
        assert tag == "SELECT 1" and type_oids == [23, 25], (tag, type_oids)
        check_ignore_arbiter(client, runner, server["sock"])
        check_ignore_arbiter_permissions(client, runner, server["sock"])
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as peer:
            client.startup(peer, "alice", "info")
            check_ignored_trigger_locks(client, runner, server["sock"], peer)
            check_concurrent_ignore_arbiter(client, runner, server["sock"], peer)
            check_concurrent_conflict_update(client, runner, server["sock"], peer)
            check_primary_key_reuse_waits(client, runner, server["sock"], peer)
            with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as ddl:
                client.startup(ddl, "alice", "info")
                check_waiting_insert_keeps_definition(client, runner, server["sock"], peer, ddl)
        check_repeated_conflict_update(client, runner, server["sock"])
        check_insert_select_rollback(client, runner, server["sock"])
        check_conflict_update_permissions(client, runner, server["sock"])
        check_ignore_arbiter_recovery(client, runner, server)
        check_finished_prepared_metadata(client, runner, server)
        print("[ON CONFLICT CONSTRAINT PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
