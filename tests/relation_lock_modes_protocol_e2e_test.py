#!/usr/bin/env python3
"""Check PostgreSQL table lock conflicts, implicit modes, savepoints and prepared ownership."""

from functools import partial
import socket

from compat import pg_diff_runner as runner
from unique_update_batch_protocol_e2e_test import check_query


MODES = ("ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE UPDATE EXCLUSIVE",
         "SHARE", "SHARE ROW EXCLUSIVE", "EXCLUSIVE", "ACCESS EXCLUSIVE")
# Indices of requests that must fail while the corresponding mode is held.
CONFLICTS = ((7,), (6, 7), (4, 5, 6, 7), (3, 4, 5, 6, 7),
             (2, 3, 5, 6, 7), (2, 3, 4, 5, 6, 7), tuple(range(1, 8)), tuple(range(8)))


def check_modes(peer, table, conflicts):
    for i, mode in enumerate(MODES):
        peer("BEGIN", "BEGIN", ready=b"T")
        sql = f"LOCK TABLE {table} IN {mode} MODE NOWAIT"
        if i in conflicts:
            peer(sql, state="55P03", ready=b"E")
        else:
            peer(sql, "LOCK TABLE", ready=b"T")
        peer("ROLLBACK", "ROLLBACK")


def check_transactions(owner, peer):
    for table in ("sales", "refunds", "invoices"):
        owner(f"CREATE TABLE {table}(id int PRIMARY KEY, value int)", "CREATE TABLE")
        owner(f"INSERT INTO {table} VALUES(1,10)", "INSERT 0 1")
    for held, conflicts in zip(MODES, CONFLICTS):
        owner("BEGIN", "BEGIN", ready=b"T")
        owner(f"LOCK TABLE sales IN {held} MODE", "LOCK TABLE", ready=b"T")
        check_modes(peer, "sales", conflicts)
        owner("ROLLBACK", "ROLLBACK")

    for sql, tag, rows, mode in (
        ("SELECT id FROM sales WHERE FALSE", "SELECT 0", (), 0),
        ("SELECT count(*) FROM sales", "SELECT 1", [("1",)], 0),
        ("SELECT id FROM sales WHERE id=1 FOR SHARE", "SELECT 1", [("1",)], 1),
        ("SELECT id FROM sales WHERE id=1 FOR UPDATE", "SELECT 1", [("1",)], 1),
        ("INSERT INTO sales VALUES(2,20)", "INSERT 0 1", (), 2),
        ("UPDATE sales SET value=0 WHERE id=9", "UPDATE 0", (), 2),
        ("DELETE FROM sales WHERE id=9", "DELETE 0", (), 2),
    ):
        owner("BEGIN", "BEGIN", ready=b"T")
        owner(sql, tag, rows, ready=b"T")
        check_modes(peer, "sales", CONFLICTS[mode])
        owner("ROLLBACK", "ROLLBACK")
    owner("BEGIN", "BEGIN", ready=b"T")
    owner("SELECT id FROM sales WHERE id=1", "SELECT 1", [("1",)], ready=b"T")
    owner("SAVEPOINT before_write", "SAVEPOINT", ready=b"T")
    owner("UPDATE sales SET value=11 WHERE id=1", "UPDATE 1", ready=b"T")
    owner("INSERT INTO refunds VALUES(2,20)", "INSERT 0 1", ready=b"T")
    check_modes(peer, "sales", CONFLICTS[2])
    check_modes(peer, "refunds", CONFLICTS[2])
    owner("ROLLBACK TO before_write", "ROLLBACK", ready=b"T")
    check_modes(peer, "sales", CONFLICTS[0])
    check_modes(peer, "refunds", ())
    owner("COMMIT", "COMMIT")
    check_modes(peer, "sales", ())

    owner("BEGIN", "BEGIN", ready=b"T")
    peer("BEGIN", "BEGIN", ready=b"T")
    for connection in (owner, peer):
        connection("LOCK TABLE sales IN ROW EXCLUSIVE MODE", "LOCK TABLE", ready=b"T")
    owner("SAVEPOINT before_share", "SAVEPOINT", ready=b"T")
    owner("LOCK TABLE sales IN SHARE MODE NOWAIT", state="55P03", ready=b"E")
    owner("ROLLBACK TO before_share", "ROLLBACK", ready=b"T")
    peer("ROLLBACK", "ROLLBACK")
    check_modes(peer, "sales", CONFLICTS[2])
    owner("LOCK TABLE sales IN SHARE MODE NOWAIT", "LOCK TABLE", ready=b"T")
    check_modes(peer, "sales", set(CONFLICTS[2]) | set(CONFLICTS[4]))
    owner("COMMIT", "COMMIT")


def prepare(owner):
    owner("BEGIN", "BEGIN", ready=b"T")
    owner("SELECT id FROM sales", "SELECT 1", [("1",)], ready=b"T")
    owner("SELECT id FROM refunds FOR UPDATE", "SELECT 1", [("1",)], ready=b"T")
    owner("INSERT INTO invoices VALUES(2,20)", "INSERT 0 1", ready=b"T")
    owner("PREPARE TRANSACTION 'checkout'", "PREPARE TRANSACTION")


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        owner = partial(check_query, client, runner, server["sock"])
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as other:
            client.startup(other, "alice", "info")
            peer = partial(check_query, client, runner, other)
            check_transactions(owner, peer)
            prepare(owner)
            for index, table in enumerate(("sales", "refunds", "invoices")):
                check_modes(peer, table, CONFLICTS[index])

        runner.restart_ours_after_crash(server, client)
        peer = partial(check_query, client, runner, server["sock"])
        for index, table in enumerate(("sales", "refunds", "invoices")):
            check_modes(peer, table, CONFLICTS[index])
        peer("ROLLBACK PREPARED 'checkout'", "ROLLBACK PREPARED")
        for table in ("sales", "refunds", "invoices"):
            check_modes(peer, table, ())
        peer("SELECT id FROM invoices ORDER BY id", "SELECT 1", [("1",)])
    finally:
        runner.stop_ours(server)
    print("[RELATION LOCKS] conflicts, statement locks, savepoints and restart passed")


if __name__ == "__main__":
    main()
