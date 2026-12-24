#!/usr/bin/env python3
"""Race temporary namespace retirement with another session's CREATE TABLE."""
from contextlib import ExitStack
import socket
import time

from compat.numeric_type_review import Review


def main():
    review = Review("DISCONNECT_TEMP_DDL")
    client = review.client
    checks = 0

    def connect():
        if review.server:
            connection = socket.create_connection(
                ("127.0.0.1", review.server["port"]), review.runner.wire_timeout())
            client.startup(connection, "alice", "info")
        else:
            host, port, user, db, password = review.runner._reference_connection_settings()
            connection = socket.create_connection(
                (host, port), review.runner.wire_timeout())
            client.startup_reference(connection, user, db, password)
        return connection

    def sql(statement, tag, rows=None, *, connection=None, ready=b"I"):
        nonlocal checks
        messages = client.simple_query(connection or review.sock, statement)
        result = review.runner.decode_wire_result(messages)
        assert result[1] is None and result[4] == tag, (statement, result)
        assert messages[-1] == (b"Z", ready), (statement, messages)
        if rows is not None:
            assert result[0] == rows, (statement, result, rows)
        checks += 1

    def verify(i):
        sql(f"SELECT id FROM durable_{i}", "SELECT 1", [[str(i)]])
        sql(f"SELECT count(*) FROM pg_class WHERE relname='durable_{i}' AND relkind='r' "
            "AND relpersistence='p'", "SELECT 1", [["1"]])
        sql(f"SELECT count(*) FROM pg_class WHERE relname='scratch_{i}' AND relpersistence='t'",
            "SELECT 1", [["0"]])

    try:
        sql("CREATE TABLE root_table(id int)", "CREATE TABLE")
        for i in range(8):
            with ExitStack() as stack:
                peers = [stack.enter_context(connect()) for _ in range(1 + i % 2)]
                for connection in peers:
                    sql(f"CREATE TEMP TABLE scratch_{i}() INHERITS (root_table)",
                        "CREATE TABLE", connection=connection)
                    sql(f"INSERT INTO scratch_{i} VALUES (1)", "INSERT 0 1", connection=connection)
                if i % 3 == 0:
                    sql("BEGIN", "BEGIN", connection=peers[0], ready=b"T")
                    sql("INSERT INTO root_table VALUES (2)", "INSERT 0 1",
                        connection=peers[0], ready=b"T")
                for connection in peers:
                    connection.shutdown(socket.SHUT_WR)
                # No sleep, reconnect, or retry before the competing DDL.
                sql(f"CREATE TABLE durable_{i}(id int PRIMARY KEY)", "CREATE TABLE")
                for connection in peers:
                    assert connection.recv(1) == b""
            sql(f"INSERT INTO durable_{i} VALUES ({i})", "INSERT 0 1")
            verify(i)
        sql("SELECT id FROM ONLY root_table", "SELECT 0", [])
        # The DDL owner needs the lock released by the departing peer.
        # Waiting for DDL before releasing that lock creates a cycle.
        with connect() as owner:
            sql("CREATE TEMP TABLE pending_cleanup(id int)", "CREATE TABLE", connection=owner)
            sql("SELECT pg_advisory_lock(101)", "SELECT 1", connection=owner)
            sql("BEGIN", "BEGIN", ready=b"T")
            sql("CREATE TABLE while_disconnecting(id int)", "CREATE TABLE", ready=b"T")
            owner.shutdown(socket.SHUT_WR)
            try:
                deadline = time.monotonic() + 5
                while True:
                    messages = client.simple_query(review.sock, "SELECT pg_try_advisory_lock(101)")
                    result = review.runner.decode_wire_result(messages)
                    assert result[1] is None and result[4] == "SELECT 1" and messages[-1] == (b"Z", b"T")
                    if result[0] == [["t"]]:
                        break
                    assert result[0] == [["f"]] and time.monotonic() < deadline, result
                    time.sleep(0.01)
                sql("SELECT pg_advisory_unlock(101)", "SELECT 1", [["t"]], ready=b"T")
            finally:
                sql("COMMIT", "COMMIT")
            assert owner.recv(1) == b""
        sql("SELECT count(*) FROM pg_class WHERE relname='pending_cleanup' AND relpersistence='t'",
            "SELECT 1", [["0"]])
        if review.server:
            review.runner.restart_ours_after_crash(review.server, client)
            review.sock = review.server["sock"]
        else:
            review.sock.close()
            review.sock = connect()
        for i in range(8):
            verify(i)
        sql("SELECT id FROM ONLY root_table", "SELECT 0", [])
        print(f"Temporary table disconnect and concurrent DDL passed {checks} checks")
    finally:
        review.close()


if __name__ == "__main__":
    main()
