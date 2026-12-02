#!/usr/bin/env python3
"""An INSERT batch must notice new publication rules without missing rows."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
import re
import socket
import sys
import time

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire

FIELDS = [("id", 23), ("note", 25)]
ENTRY = re.compile(r"table feed_orders: INSERT: DBMS_TUPLE_V1:(.*) \(xid [1-9]\d* lsn [1-9]\d*\)")


def inspect(check, wire, sql, tag, *, ready=b"I", count=True):
    messages = wire.send_statements(sql)
    assert [m for m in messages if m[0] in (b"E", b"C", b"Z")] == [(b"C", tag.encode()+b"\0"), (b"Z", ready)], (sql, messages)
    if count:
        check.cases += 1
    return check.client.data_row_values(messages)


def shared_sql(check, owner, other):
    q = lambda w, sql, tag, rows=(), **kw: check.query(w, sql, tag, rows, **kw)
    q(owner, "CREATE TABLE feed_common(id int PRIMARY KEY,note text)", "CREATE TABLE")
    q(owner, "BEGIN", "BEGIN", ready=b"T")
    q(owner, "SAVEPOINT no_feed", "SAVEPOINT", ready=b"T")
    q(owner, "CREATE PUBLICATION common_feed FOR TABLE feed_common WITH(publish='insert')", "CREATE PUBLICATION", ready=b"T")
    view = "SELECT tablename FROM pg_publication_tables WHERE pubname='common_feed'"
    q(owner, view, "SELECT 1", [("feed_common",)], ready=b"T")
    q(other, view, "SELECT 0")
    q(owner, "ROLLBACK TO no_feed", "ROLLBACK", ready=b"T")
    q(owner, view, "SELECT 0", ready=b"T")
    q(owner, "INSERT INTO feed_common VALUES(1,NULL),(2,'NULL') RETURNING *", "INSERT 0 2",
      [(1, None), (2, "NULL")], fields=FIELDS, fmt=1, ready=b"T")
    q(owner, "COMMIT", "COMMIT")
    q(other, "SELECT id,note FROM feed_common ORDER BY id", "SELECT 2", [(1, None), (2, "NULL")])
    q(owner, "DROP TABLE feed_common", "DROP TABLE")


def local_stream(check, owner, publisher, gate, database, restart):
    def q(w, sql, tag, rows=(), **kw):
        check.query(w, sql, tag, rows, **kw)

    def write(w, first, ready=b"I"):
        q(w, f"INSERT INTO feed_orders VALUES({first},'a'),({first+1},'NULL'),({first+2},NULL) RETURNING *",
          "INSERT 0 3", [(first, "a"), (first+1, "NULL"), (first+2, None)], fields=FIELDS, fmt=1, ready=ready)

    def create_slot(w, name):
        slot = inspect(check, w, f"CREATE REPLICATION SLOT {name} LOGICAL dbms_test_decoding", "SELECT 1")
        assert len(slot) == 1 and slot[0][0] == name.encode() and slot[0][1].isdigit()

    def changes(w, groups, slot="insert_feed_slot"):
        found = inspect(check, w, f"SHOW LOGICAL CHANGES FOR SLOT {slot}", f"SELECT {len(groups)}")
        assert len(found) == len(groups)
        for [data], expected in zip(found, groups):
            cells = []
            for line in data.decode().splitlines():
                match = ENTRY.fullmatch(line)
                assert match, line
                cells.append(json.loads(match.group(1)))
            assert cells == [[["int", str(i)], ["text", value]] for i, value in expected], cells

    def no_files():
        assert not list(database.glob("*.publication")) and not list(database.glob("*.pubtxn"))

    q(owner, "SET compatibility_mode=extended", "SET")
    q(owner, "CREATE TABLE feed_orders(id int PRIMARY KEY,note text)", "CREATE TABLE")
    create_slot(owner, "insert_feed_slot")
    changes(owner, [])
    no_files()
    write(owner, 1)
    changes(owner, [])
    q(owner, "CREATE SEQUENCE publication_gate", "CREATE SEQUENCE")
    q(owner, "CREATE TABLE publication_guard(id int PRIMARY KEY,hits int)", "CREATE TABLE")
    q(owner, "INSERT INTO publication_guard VALUES(1,0)", "INSERT 0 1")
    q(owner, "CREATE FUNCTION insert_feed_hook() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN "
      "IF NEW.id=5 THEN CREATE PUBLICATION local_feed FOR TABLE feed_orders; END IF; "
      "IF NEW.id=22 THEN PERFORM setval('publication_gate',220000); "
      "UPDATE publication_guard SET hits=hits+1 WHERE id=1; END IF; RETURN 0; END $$", "CREATE FUNCTION")
    trigger = ("CREATE TRIGGER insert_feed_hook BEFORE INSERT ON feed_orders FOR EACH ROW "
               "EXECUTE FUNCTION insert_feed_hook()")
    q(owner, trigger, "CREATE TRIGGER")
    q(owner, "BEGIN", "BEGIN", ready=b"T")
    q(owner, "SAVEPOINT initial_state", "SAVEPOINT", ready=b"T")
    write(owner, 4, b"T")
    q(owner, "ROLLBACK TO initial_state", "ROLLBACK", ready=b"T")
    q(owner, "COMMIT", "COMMIT")
    changes(owner, [])
    no_files()
    write(owner, 4)
    expected = [[(6, None)]]
    changes(owner, expected)
    q(owner, "DROP PUBLICATION local_feed", "DROP PUBLICATION")
    q(owner, "DROP TRIGGER insert_feed_hook ON feed_orders", "DROP TRIGGER")
    no_files()

    def concurrent_publication(first, prepared):
        q(gate, "BEGIN", "BEGIN", ready=b"T")
        if prepared:
            q(gate, "SELECT id FROM publication_guard WHERE id=1 FOR UPDATE", "SELECT 1", [(1,)], ready=b"T")
        else:
            q(gate, f"INSERT INTO feed_orders VALUES({first+1},'held')", "INSERT 0 1", ready=b"T")
        q(publisher, "BEGIN", "BEGIN", ready=b"T")
        q(publisher, "CREATE PUBLICATION peer_feed FOR TABLE feed_orders", "CREATE PUBLICATION", ready=b"T")
        # The first scan sees an empty directory or a not-yet-committed
        # journal. The publisher decides only after the second row reaches
        # the gate. No new CREATE runs between the cached and the later row.
        no_files()
        if prepared:
            q(publisher, "PREPARE TRANSACTION 'peer_feed_pending'", "PREPARE TRANSACTION")
            assert list(database.glob("*.pubtxn")) and not list(database.glob("*.publication"))
        with ThreadPoolExecutor(1) as pool:
            inserting = pool.submit(write, owner, first)
            try:
                deadline = time.monotonic() + 12
                while True:
                    if prepared:
                        [[value]] = inspect(check, publisher, "SELECT nextval('publication_gate')", "SELECT 1", count=False)
                        if int(value) > (first+1)*10000:
                            break
                    else:
                        # The first row has acquired its own key lock and the
                        # second is now waiting for the held key. No nested
                        # DML or SQL command has changed the batch identity.
                        frames = publisher.send_statements("SELECT * FROM pg_locks")
                        locks = check.client.data_row_values(frames)
                        assert [frame for frame in frames if frame[0] in (b"E", b"C", b"Z")] == [
                            (b"C", f"SELECT {len(locks)}\0".encode()), (b"Z", b"T")], frames
                        keys = [row for row in locks if len(row) == 5 and row[2].startswith(b"info\x1ffeed_orders:")
                                and row[3:] == [b"exclusive", b"t"]]
                        if len(keys) == 2 and any(row[-2:] == [b"wait", b"f"] for row in locks):
                            break
                    if inserting.done():
                        inserting.result()
                        raise AssertionError("INSERT completed before the row trigger reached its gate")
                    assert time.monotonic() < deadline, "row trigger did not reach its gate"
                    time.sleep(0.02)
                assert not inserting.done(), "the guard row did not block the INSERT"
                if prepared:
                    q(publisher, "COMMIT PREPARED 'peer_feed_pending'", "COMMIT PREPARED")
                else:
                    q(publisher, "COMMIT", "COMMIT")
            finally:
                terminal = "COMMIT" if prepared else "ROLLBACK"
                q(gate, terminal, terminal)
            inserting.result(timeout=15)
        expected.append([(first+2, None)])
        changes(owner, expected)

    concurrent_publication(11, False)
    q(owner, "DROP PUBLICATION peer_feed", "DROP PUBLICATION")
    no_files()
    q(owner, trigger, "CREATE TRIGGER")
    concurrent_publication(21, True)
    owner = restart()
    q(owner, "SET compatibility_mode=extended", "SET")
    # The old slot is invalidated on restart because preview output is in
    # memory. An independent slot can observe the recovered publication.
    q(owner, "SHOW LOGICAL CHANGES FOR SLOT insert_feed_slot", None, state="55000")
    create_slot(owner, "recovered_feed_slot")
    q(owner, "SELECT id,note FROM feed_orders ORDER BY id", "SELECT 12",
      [(i+off, value) for i in (1, 4, 11, 21) for off, value in enumerate(("a", "NULL", None))], fields=FIELDS, fmt=1)
    write(owner, 31)
    changes(owner, [[(31, "a"), (32, "NULL"), (33, None)]], "recovered_feed_slot")
    q(owner, "DROP PUBLICATION peer_feed", "DROP PUBLICATION")
    no_files()
    corrupt = database / "invalid.publication"
    try:
        corrupt.write_text("incomplete\n")
        q(owner, "INSERT INTO feed_orders VALUES(101,'bad'),(102,'bad')", None, state="58030")
    finally:
        corrupt.unlink()
    q(owner, "SELECT id FROM feed_orders WHERE id>=101", "SELECT 0")


def main():
    assert sys.argv[1:] in ([], ["--reference18"])
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if sys.argv[1:]:
            host, port, user, db, password = runner._reference_connection_settings()

            def connect():
                conn = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
                client.startup_reference(conn, user, db, password)
                return Wire(client, conn)

            owner, other = connect(), connect()
            runner.verify_reference_version(client, owner.sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)

            def connect():
                conn = scope.enter_context(closing(socket.create_connection(("127.0.0.1", service["port"]), timeout=runner.wire_timeout())))
                client.startup(conn, "alice", "info")
                return Wire(client, conn)

            owner, other = Wire(client, service["sock"]), connect()
        shared_sql(check, owner, other)
        if not sys.argv[1:]:
            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"])

            local_stream(check, owner, other, connect(), Path(service["dir"]) / "info", restart)
    print(f"[INSERT PUBLICATIONS] {check.cases} protocol checks passed")


if __name__ == "__main__":
    main()
