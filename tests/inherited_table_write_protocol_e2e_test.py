#!/usr/bin/env python3
"""Inherited writes must change real descendant rows inside one transaction."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


class Checks:
    def __init__(self, client):
        self.client = client
        self.cases = 0

    def query(self, wire, sql, tag=None, rows=(), fields=None, *, state=None,
              ready=b"I", fmt=None, unordered=False, allow_prefix=False):
        if fmt is None:
            messages = wire.send_statements(sql)
        else:
            messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        self.cases += 1
        errors = [self.client.diagnostic_fields(body) for kind, body in messages if kind == b"E"]
        assert [e.get(b"C", b"").decode() for e in errors] == ([state] if state else []), (sql, errors)
        tags = [body.rstrip(b"\0").decode() for kind, body in messages if kind == b"C"]
        assert tags == ([tag] if tag else []) and messages[-1] == (b"Z", ready), (sql, tags, messages[-1])
        decoded = self.client.data_row_values(messages)
        integer_widths = {20: 8, 21: 2, 23: 4}
        def cell(value, oid):
            if value is None:
                return None
            if fmt == 1 and oid in integer_widths:
                return int(value).to_bytes(integer_widths[oid], "big", signed=True)
            return str(value).encode()
        expected = [[cell(v, fields[i][1] if fields else None) for i, v in enumerate(row)] for row in rows]
        if unordered:
            decoded.sort(key=lambda row: row[0])
            expected.sort(key=lambda row: row[0])
        if not allow_prefix:
            assert decoded == expected, (sql, decoded, expected)
        if fields is not None:
            found = self.client.row_description_fields(messages)
            described = [(f[0].decode(), f[3], f[4], f[-1]) for f in found]
            wanted = [(name, oid, integer_widths.get(oid, -1), fmt or 0) for name, oid in fields]
            assert described == wanted, (sql, described, wanted)


RESULT = [("id", 23), ("qty", 23), ("memo", 25)]
ORIGINAL = [(1, 5, "root"), (2, 10, None), (3, 6, "NULL"), (4, 7, "π")]
ALL_ROWS = "SELECT id,qty,memo FROM deliveries ORDER BY id"
EAST = "SELECT district,id,qty,memo FROM ONLY delivery_east"


def fixture(check, wire):
    for sql, tag in (
        ("CREATE TABLE deliveries(id int PRIMARY KEY,qty int,memo text)", "CREATE TABLE"),
        ("CREATE TABLE delivery_east(district text,qty int CHECK(qty<11),"
         "id int PRIMARY KEY,memo text)", "CREATE TABLE"),
        ("ALTER TABLE delivery_east INHERIT deliveries", "ALTER TABLE"),
        ("CREATE TABLE delivery_west(code int) INHERITS(deliveries)", "CREATE TABLE"),
        ("CREATE TABLE delivery_day(period int) INHERITS(delivery_east,delivery_west)", "CREATE TABLE"),
        ("INSERT INTO deliveries VALUES(1,5,'root')", "INSERT 0 1"),
        ("INSERT INTO delivery_east VALUES('east',10,2,NULL)", "INSERT 0 1"),
        ("INSERT INTO delivery_west(id,qty,memo,code) VALUES(3,6,'NULL',90)", "INSERT 0 1"),
        ("INSERT INTO delivery_day(id,qty,memo,district,code,period) VALUES(4,7,'π','shared',91,1)", "INSERT 0 1"),
        ("CREATE TABLE delivery_changes(id int PRIMARY KEY,delta int)", "CREATE TABLE"),
        ("INSERT INTO delivery_changes VALUES(2,-2),(4,2)", "INSERT 0 2"),
    ):
        check.query(wire, sql, tag)


def writes(check, wire):
    def sql(statement, tag=None, rows=(), fields=None, **kwargs):
        check.query(wire, statement, tag, rows, fields, **kwargs)
    for fmt in (None, 0, 1):
        sql("BEGIN", "BEGIN", ready=b"T")
        sql("UPDATE deliveries * AS d SET qty=d.qty+1 WHERE d.id<>2 RETURNING d.*",
            "UPDATE 3", [(1, 6, "root"), (3, 7, "NULL"), (4, 8, "π")], RESULT,
            ready=b"T", fmt=fmt, unordered=True)
        sql("SELECT id,qty FROM ONLY delivery_day", "SELECT 1", [(4, 8)], ready=b"T")
        sql("UPDATE ONLY (deliveries) SET qty=9 WHERE id=1 RETURNING *",
            "UPDATE 1", [(1, 9, "root")], RESULT, ready=b"T", fmt=fmt)
        sql("UPDATE deliveries d SET qty=d.qty+x.delta FROM delivery_changes x "
            "WHERE d.id=x.id RETURNING d.*", "UPDATE 2", [(2, 8, None), (4, 10, "π")], RESULT,
            ready=b"T", fmt=fmt, unordered=True)
        sql(EAST, "SELECT 1", [("east", 2, 8, None)], ready=b"T")
        sql("DELETE FROM deliveries * d USING delivery_changes x "
            "WHERE d.id=x.id RETURNING d.*", "DELETE 2", [(2, 8, None), (4, 10, "π")], RESULT,
            ready=b"T", fmt=fmt, unordered=True)
        sql("DELETE FROM ONLY (deliveries) WHERE id=3 RETURNING *", "DELETE 0",
            [], RESULT, ready=b"T", fmt=fmt)
        sql(ALL_ROWS, "SELECT 2", [(1, 9, "root"), (3, 7, "NULL")], RESULT, ready=b"T")
        sql("ROLLBACK", "ROLLBACK")
        sql(ALL_ROWS, "SELECT 4", ORIGINAL, RESULT)

    for state, statement in (
        ("23514", "UPDATE deliveries SET qty=qty+1 RETURNING *"),
        ("22012", "DELETE FROM deliveries RETURNING id,CASE WHEN id=4 THEN 1/(id-4) ELSE qty END"),
    ):
        sql("BEGIN", "BEGIN", ready=b"T")
        sql("SAVEPOINT before_write", "SAVEPOINT", ready=b"T")
        sql(statement, state=state, ready=b"E", allow_prefix=True)
        sql(ALL_ROWS, state="25P02", ready=b"E")
        sql("ROLLBACK TO SAVEPOINT before_write", "ROLLBACK", ready=b"T")
        sql(ALL_ROWS, "SELECT 4", ORIGINAL, RESULT, ready=b"T")
        sql(EAST, "SELECT 1", [("east", 2, 10, None)], ready=b"T")
        sql("COMMIT", "COMMIT")

    for statement, tag in (
        ("CREATE TABLE quantities(id int,qty int DEFAULT 2,"
         "total int GENERATED ALWAYS AS(qty*3) STORED)", "CREATE TABLE"),
        ("CREATE TABLE local_quantities(qty int DEFAULT 7,id int,"
         "total int GENERATED ALWAYS AS(qty*4) STORED, note text)", "CREATE TABLE"),
        ("ALTER TABLE local_quantities INHERIT quantities", "ALTER TABLE"),
        ("INSERT INTO quantities(id,qty) VALUES(1,3)", "INSERT 0 1"),
        ("INSERT INTO local_quantities(id,qty,note) VALUES(2,3,'keep')", "INSERT 0 1"),
    ):
        sql(statement, tag)
    sql("UPDATE quantities SET qty=DEFAULT RETURNING id,qty,total", "UPDATE 2",
        [(1, 2, 6), (2, 2, 8)], [("id", 23), ("qty", 23), ("total", 23)],
        fmt=1, unordered=True)
    sql("SELECT note,qty,total FROM ONLY local_quantities", "SELECT 1", [("keep", 2, 8)])
    sql("DROP TABLE local_quantities,quantities", "DROP TABLE")

    for statement, tag in (
        ("CREATE TABLE virtual_amounts(id int,qty int,"
         "total int GENERATED ALWAYS AS(qty*3) VIRTUAL)", "CREATE TABLE"),
        ("CREATE TABLE local_amounts(qty int,id int,"
         "total int GENERATED ALWAYS AS(qty*4) VIRTUAL)", "CREATE TABLE"),
        ("ALTER TABLE local_amounts INHERIT virtual_amounts", "ALTER TABLE"),
        ("INSERT INTO virtual_amounts(id,qty) VALUES(1,2)", "INSERT 0 1"),
        ("INSERT INTO local_amounts(id,qty) VALUES(2,2)", "INSERT 0 1"),
    ):
        sql(statement, tag)
    sql("UPDATE virtual_amounts SET qty=qty+1 WHERE total=8", "UPDATE 0")
    sql("UPDATE virtual_amounts SET qty=qty+1 WHERE total=6 "
        "RETURNING WITH (OLD AS before_row, NEW AS after_row) "
        "id,before_row.total AS before,after_row.total AS after",
        "UPDATE 2", [(1, 6, 9), (2, 6, 9)], [("id", 23), ("before", 23), ("after", 23)],
        fmt=1, unordered=True)
    sql("SELECT total FROM ONLY local_amounts", "SELECT 1", [(12,)])
    sql("DELETE FROM virtual_amounts RETURNING id,total", "DELETE 2", [(1, 9), (2, 9)],
        [("id", 23), ("total", 23)], fmt=1, unordered=True)
    sql("SELECT count(*) FROM ONLY local_amounts", "SELECT 1", [(0,)])
    sql("DROP TABLE local_amounts,virtual_amounts", "DROP TABLE")


def transactions(check, owner, peer, restart=None):
    def q(w, statement, tag, rows=(), **kwargs):
        check.query(w, statement, tag, rows, **kwargs)
    later = [(1, 4, "root"), (2, 9, None), (3, 5, "NULL"), (4, 6, "π")]
    if restart is not None:
        q(owner, "BEGIN", "BEGIN", ready=b"T")
        q(owner, "UPDATE deliveries SET qty=qty-1", "UPDATE 4", ready=b"T")
        q(owner, ALL_ROWS, "SELECT 4", later, ready=b"T")
        q(peer, ALL_ROWS, "SELECT 4", ORIGINAL)
        owner, peer = restart()
        q(owner, ALL_ROWS, "SELECT 4", ORIGINAL)

    for mode, visible in (("ROLLBACK", ORIGINAL), ("COMMIT", later)):
        q(owner, "BEGIN", "BEGIN", ready=b"T")
        q(owner, "UPDATE deliveries SET qty=qty-1", "UPDATE 4", ready=b"T")
        q(owner, "SAVEPOINT keep_rows", "SAVEPOINT", ready=b"T")
        q(owner, "DELETE FROM deliveries WHERE id=4 RETURNING qty", "DELETE 1", [(6,)], ready=b"T")
        q(owner, "ROLLBACK TO keep_rows", "ROLLBACK", ready=b"T")
        q(owner, ALL_ROWS, "SELECT 4", later, ready=b"T")
        q(peer, ALL_ROWS, "SELECT 4", ORIGINAL)
        q(owner, "PREPARE TRANSACTION 'delivery_change'", "PREPARE TRANSACTION")
        if restart is not None:
            owner, peer = restart()
        q(peer, ALL_ROWS, "SELECT 4", ORIGINAL)
        q(peer, "SET lock_timeout='150ms'", "SET")
        q(peer, "BEGIN", "BEGIN", ready=b"T")
        check.query(peer, "LOCK TABLE ONLY delivery_day IN ACCESS EXCLUSIVE MODE", state="55P03", ready=b"E")
        q(peer, "ROLLBACK", "ROLLBACK")
        q(peer, f"{mode} PREPARED 'delivery_change'", f"{mode} PREPARED")
        if restart is not None:
            owner, peer = restart()
        q(peer, ALL_ROWS, "SELECT 4", visible)
        q(peer, EAST, "SELECT 1", [("east", 2, visible[1][1], None)])
    q(owner, "DROP TABLE delivery_day,delivery_east,delivery_west,deliveries,delivery_changes", "DROP TABLE")


def main():
    client = runner.load_protocol_client()
    check = Checks(client)
    reference = sys.argv[1:] == ["--reference18"]
    assert not sys.argv[1:] or reference
    with ExitStack() as life:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            def connect():
                conn = life.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
                client.startup_reference(conn, user, database, password)
                return Wire(client, conn)
            owner, peer = connect(), connect()
            runner.verify_reference_version(client, owner.sock)
            restart = None
        else:
            server = runner.start_ours(client)
            life.callback(runner.stop_ours, server)
            def connect():
                conn = life.enter_context(closing(socket.create_connection(("127.0.0.1", server["port"]),
                                                                          timeout=runner.wire_timeout())))
                client.startup(conn, "alice", "info")
                return Wire(client, conn)
            owner, peer = Wire(client, server["sock"]), connect()
            def restart():
                runner.restart_ours_after_crash(server, client)
                return Wire(client, server["sock"]), connect()
        fixture(check, owner)
        writes(check, owner)
        transactions(check, owner, peer, restart)
    print("[INHERITED TABLE WRITE]", check.cases, "protocol checks passed", flush=True)


if __name__ == "__main__":
    main()
