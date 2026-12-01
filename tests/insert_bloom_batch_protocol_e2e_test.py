#!/usr/bin/env python3
"""Check batched INSERT and the physical Bloom entries across DDL and recovery."""
from collections import Counter
from contextlib import ExitStack, closing
from pathlib import Path
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from reindex_access_methods_protocol_e2e_test import crc32c
from session_setting_functions_protocol_e2e_test import Wire


def check_index(database, relation, column, expected):
    meta = database / f"{relation}.bloomidx"
    path = database / f"{relation}_{column}.bidx"
    if expected is None:
        assert not path.exists() and (not meta.exists() or column not in meta.read_text().splitlines())
        return
    assert meta.read_text().splitlines() == [column]
    raw = path.read_bytes()
    assert raw[:4] == b"BLM2" and crc32c(raw[:-4]) == int.from_bytes(raw[-4:], "little")
    _, bits, hashes, nkeys = struct.unpack_from("<IIII", raw)
    assert bits % 64 == 0 and hashes > 0
    keys, rids, offset = {}, set(), 16
    for _ in range(nkeys):
        length, = struct.unpack_from("<I", raw, offset)
        offset += 4
        key = raw[offset:offset + length].decode()
        offset += length
        count, = struct.unpack_from("<I", raw, offset)
        offset += 4
        entries = struct.unpack_from(f"<{count}Q", raw, offset)
        offset += 8 * count
        assert count > 0 and key not in keys
        assert len(set(entries)) == count and rids.isdisjoint(entries)
        keys[key] = count
        rids.update(entries)
    assert offset == len(raw) - 4 and keys == Counter(value for _, value in expected if value is not None), keys


def exercise(check, owner, peer, directory, reconnect):
    source = [(1, None), (2, "NULL"), (3, ""), (4, "秦"), (5, "NULL")]
    fields = [("id", 23), ("note", 25)]
    target, column = "bloom_batch", "note"
    method = "bloom" if directory else "btree"
    create_idx = f"CREATE INDEX memo_idx ON {target} USING {method}(note)"

    def q(sql, tag, rows=(), **kwargs):
        check.query(owner, sql, tag, rows, **kwargs)

    def stage(offset, expected, *, ready=b"I"):
        q(f"INSERT INTO {target} SELECT id+{offset},note FROM batch_input ORDER BY id RETURNING *",
          "INSERT 0 5", expected, fields=fields, fmt=1, ready=ready)

    def contents(wire, expected, *, ready=b"I"):
        check.query(wire, f"SELECT id,{column} FROM {target} ORDER BY id", f"SELECT {len(expected)}",
                    expected, fields=[("id", 23), (column, 25)], fmt=1, ready=ready)

    def image(expected):
        if directory:
            check_index(directory, target, column, expected)

    q("CREATE TABLE batch_input(id int, note text)", "CREATE TABLE")
    q("INSERT INTO batch_input VALUES (1,NULL),(2,'NULL'),(3,''),(4,'秦'),(5,'NULL')", "INSERT 0 5")
    q(f"CREATE TABLE {target}(id int PRIMARY KEY, note text)", "CREATE TABLE")
    q("BEGIN", "BEGIN", ready=b"T")
    stage(0, source, ready=b"T")
    image(None)
    contents(peer, [])
    check.query(peer, "SET lock_timeout=80", "SET")
    check.query(peer, create_idx, state="55P03")
    q("COMMIT", "COMMIT")
    q(create_idx, "CREATE INDEX")
    image(source)
    q(f"INSERT INTO {target} SELECT * FROM batch_input WHERE id<0", "INSERT 0 0")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_rows", "SAVEPOINT", ready=b"T")
    temporary = [(i + 10, v) for i, v in source]
    stage(10, temporary, ready=b"T")
    contents(owner, source + temporary, ready=b"T")
    contents(peer, source)
    q("ROLLBACK TO before_rows", "ROLLBACK", ready=b"T")
    contents(owner, source, ready=b"T")
    kept = [(i + 20, v) for i, v in source]
    stage(20, kept, ready=b"T")
    q("COMMIT", "COMMIT")
    committed = source + kept
    image(committed)

    q("BEGIN", "BEGIN", ready=b"T")
    stage(10, temporary, ready=b"T")
    if reconnect:
        owner, peer = reconnect()
    else:
        q("ROLLBACK", "ROLLBACK")
    contents(peer, committed)
    image(committed)
    q(f"SELECT id FROM {target} WHERE note='NULL' ORDER BY id", "SELECT 4", [(2,), (5,), (22,), (25,)])

    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_drop", "SAVEPOINT", ready=b"T")
    q("DROP INDEX memo_idx", "DROP INDEX", ready=b"T")
    image(None)
    stage(10, temporary, ready=b"T")
    q("ROLLBACK TO before_drop", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    contents(owner, committed)
    image(committed)
    q("DROP INDEX memo_idx", "DROP INDEX")
    stage(30, [(i + 30, v) for i, v in source])
    image(None)
    committed += [(i + 30, v) for i, v in source]
    q(create_idx, "CREATE INDEX")
    q(f"ALTER TABLE {target} RENAME COLUMN note TO memo", "ALTER TABLE")
    column = "memo"
    fields[1] = (column, 25)
    q(f"ALTER TABLE {target} RENAME TO bloom_filed", "ALTER TABLE")
    target = "bloom_filed"
    stage(40, [(i + 40, v) for i, v in source])
    committed += [(i + 40, v) for i, v in source]
    if reconnect:
        owner, peer = reconnect()
    contents(peer, committed)
    image(committed)
    if directory:
        check_index(directory, "bloom_batch", "note", None)
        check_index(directory, "bloom_batch", "memo", None)
    q(f"DROP TABLE {target},batch_input", "DROP TABLE")


def nested_ddl(check, wire, directory):
    def q(sql, tag, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE bloom_live(id int PRIMARY KEY,note text)", "CREATE TABLE")
    q("CREATE FUNCTION edit_bloom_in_batch() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN "
      "IF NEW.id=2 THEN CREATE INDEX live_note ON bloom_live USING bloom(note); END IF; "
      "IF NEW.id=12 THEN DROP INDEX live_note; END IF; RETURN 0; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER edit_bloom_in_batch BEFORE INSERT ON bloom_live FOR EACH ROW "
      "EXECUTE FUNCTION edit_bloom_in_batch()", "CREATE TRIGGER")
    first = [(1, "before-index"), (2, "during-create"), (3, "after-create")]
    q("INSERT INTO bloom_live VALUES (1,'before-index'),(2,'during-create'),(3,'after-create') RETURNING *",
      "INSERT 0 3", first, fields=[("id", 23), ("note", 25)], fmt=1)
    # By the time the second row begins, the current INSERT has already seen
    # no Bloom declaration. The newly created index must still get every RID.
    check_index(directory, "bloom_live", "note", first)

    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_batch", "SAVEPOINT", ready=b"T")
    second = [(11, "before-drop"), (12, "during-drop"), (13, "after-drop")]
    q("INSERT INTO bloom_live VALUES (11,'before-drop'),(12,'during-drop'),(13,'after-drop') RETURNING *",
      "INSERT 0 3", second, fields=[("id", 23), ("note", 25)], fmt=1, ready=b"T")
    check_index(directory, "bloom_live", "note", None)
    q("SELECT id,note FROM bloom_live ORDER BY id", "SELECT 6", first + second, ready=b"T")
    q("ROLLBACK TO before_batch", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    q("SELECT id,note FROM bloom_live ORDER BY id", "SELECT 3", first)
    check_index(directory, "bloom_live", "note", first)


def main():
    assert sys.argv[1:] in ([], ["--reference18"])
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if sys.argv[1:]:
            host, port, user, database, password = runner._reference_connection_settings()

            def connect():
                sock = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
                client.startup_reference(sock, user, database, password)
                return Wire(client, sock)

            owner, peer = connect(), connect()
            runner.verify_reference_version(client, owner.sock)
            exercise(check, owner, peer, None, None)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)

            def peer():
                sock = scope.enter_context(closing(socket.create_connection(
                    ("127.0.0.1", service["port"]), timeout=runner.wire_timeout())))
                client.startup(sock, "alice", "info")
                return Wire(client, sock)

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"]), peer()

            directory = Path(service["dir"]) / "info"
            exercise(check, Wire(client, service["sock"]), peer(), directory, restart)
            nested_ddl(check, Wire(client, service["sock"]), directory)
    print(f"[INSERT BLOOM BATCH] {check.cases} protocol checks passed")


if __name__ == "__main__":
    main()
