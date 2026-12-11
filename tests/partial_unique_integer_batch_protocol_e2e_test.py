#!/usr/bin/env python3
"""Keep partial unique indexes and heap rows in sync across batch writes."""

import socket
import sys
import uuid

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    table = "unique_batch_" + uuid.uuid4().hex[:8]
    put = f"INSERT INTO {table} VALUES "
    upsert = " ON CONFLICT(n) WHERE active DO UPDATE SET id=excluded.id"
    checks = 0

    def command(sql, tag, ready=b"I"):
        nonlocal checks
        wire.command(sql, tag, ready)
        checks += 1

    def error(sql, state, ready=b"I"):
        nonlocal checks
        wire.query(sql, tag=None, state=state, ready=ready)
        checks += 1

    def ids(condition, *expected, ready=b"I"):
        nonlocal checks
        sql = f"SELECT id FROM {table} WHERE {condition} ORDER BY id"
        wire.query(sql, rows=[(str(value),) for value in expected], fields=[("id", 23)],
                   tag=f"SELECT {len(expected)}", ready=ready)
        checks += 1

    def copy(payload, *, tag=None, state=None, ready=b"I"):
        nonlocal checks
        sql = f"COPY {table} FROM STDIN"
        begin_copy(client, wire.sock, sql)
        messages = wire.exchange(wire.packet(b"d", payload) + wire.packet(b"c"))
        wire.check(sql, messages, tag=tag, state=state, ready=ready)
        checks += 1

    try:
        command(f"CREATE TABLE {table}(id int, n bigint, active boolean)", "CREATE TABLE")
        command(put + "(1,100,true),(2,100,false)", "INSERT 0 2")
        command(f"CREATE UNIQUE INDEX {table}_active ON {table}(n) WHERE active", "CREATE INDEX")
        command(put + "(3,200,true),(4,201,true),(5,100,NULL),(6,NULL,true),(7,NULL,true)", "INSERT 0 5")
        ids("n=100", 1, 2, 5)
        ids("n IS NULL", 6, 7)
        error(put + "(8,202,true),(9,203,true),(10,202,true)", "23505")
        ids("n BETWEEN 202 AND 203")
        error(put + "(8,202,true),(9,202,true)" + upsert, "21000")
        ids("n=202")

        command("BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", b"T")
        command(put + "(8,202,true),(9,203,true)", "INSERT 0 2", b"T")
        command("SAVEPOINT before_retry", "SAVEPOINT", b"T")
        error(put + "(10,204,true),(11,202,true)", "23505", b"E")
        command("ROLLBACK TO before_retry", "ROLLBACK", b"T")
        ids("n BETWEEN 202 AND 204", 8, 9, ready=b"T")
        copy(b"10\t204\tt\n11\t205\tt\n", tag="COPY 2", ready=b"T")

        # Undo both an update and a deletion before trying their old keys again.
        command("SAVEPOINT before_edits", "SAVEPOINT", b"T")
        command(f"UPDATE {table} SET active=false WHERE id=8", "UPDATE 1", b"T")
        command(f"DELETE FROM {table} WHERE id=9", "DELETE 1", b"T")
        command(put + "(80,202,true),(90,203,true)", "INSERT 0 2", b"T")
        command("ROLLBACK TO before_edits", "ROLLBACK", b"T")
        error(put + "(12,206,true),(13,203,true)", "23505", b"E")
        command("ROLLBACK TO before_edits", "ROLLBACK", b"T")
        ids("n BETWEEN 202 AND 206", 8, 9, 10, 11, ready=b"T")
        command(put + "(12,206,true),(13,207,true)", "INSERT 0 2", b"T")
        command("COMMIT", "COMMIT")

        # If a conflict updates an existing row, later rows still check correctly.
        command(put + "(14,202,true),(15,208,true),(16,209,true)" + upsert, "INSERT 0 3")
        ids("n BETWEEN 202 AND 209", 9, 10, 11, 12, 13, 14, 15, 16)
        copy(b"17\t210\tt\n18\t211\tt\n19\t208\tt\n", state="23505")
        ids("n BETWEEN 210 AND 211")
        copy(b"17\t210\tt\n18\t211\tt\n", tag="COPY 2")
        ids("n BETWEEN 210 AND 211", 17, 18)

        command("BEGIN", "BEGIN", b"T")
        command(put + "(19,212,true),(20,213,true),(21,214,true)", "INSERT 0 3", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        ids("n BETWEEN 210 AND 214", 17, 18)
        command(put + "(19,212,true),(20,213,true),(21,214,true)", "INSERT 0 3")
        error(put + "(22,210,true)", "23505")
        ids("n BETWEEN 210 AND 214", 17, 18, 19, 20, 21)
        print(f"{checks} partial unique batch checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            wire.sock.close()


if __name__ == "__main__":
    main()
