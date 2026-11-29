#!/usr/bin/env python3
"""Autocommit recheck failures preserve SQLSTATE after rollback and cleanup."""

import importlib.util
import socket
import struct
from pathlib import Path


def action_runner(client, runner, sock):
    def run(sql, tag=None, rows=None, state=None, ready=b"T"):
        messages = client.simple_query(sock, sql)
        actual_rows, actual_state, _, _, _ = runner.decode_wire_result(messages)
        tags = [body for kind, body in messages if kind == b"C"]
        assert actual_state == state and messages[-1] == (b"Z", ready), (sql, messages)
        assert tags == ([] if tag is None else [tag.encode() + b"\0"]), (sql, messages)
        if rows is not None:
            assert actual_rows == rows, (sql, actual_rows, rows)

    return run


def check_referenced_actions(client, runner, sock, restrict_sqlstate="23503"):
    run = action_runner(client, runner, sock)

    run("CREATE TABLE deferred_parent(id int PRIMARY KEY, code int UNIQUE)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE deferred_child(id int PRIMARY KEY, code int, CONSTRAINT delayed_child_fk "
        "FOREIGN KEY(code) REFERENCES deferred_parent(code) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO deferred_parent VALUES(1,10),(2,20)", "INSERT 0 2", ready=b"I")
    run("INSERT INTO deferred_child VALUES(1,10),(2,20)", "INSERT 0 2", ready=b"I")

    run("BEGIN", "BEGIN")
    run("UPDATE deferred_parent SET code=30 WHERE id=1", "UPDATE 1")
    run("UPDATE deferred_child SET code=30 WHERE id=1", "UPDATE 1")
    run("COMMIT", "COMMIT", ready=b"I")

    run("BEGIN", "BEGIN")
    run("DELETE FROM deferred_parent WHERE id=2", "DELETE 1")
    run("COMMIT", state="23503", ready=b"I")
    run("SELECT id,code FROM deferred_parent ORDER BY id", "SELECT 2",
        [["1", "30"], ["2", "20"]], ready=b"I")
    run("DELETE FROM deferred_parent WHERE id=2", state="23503", ready=b"I")
    run("BEGIN", "BEGIN")
    run("DELETE FROM deferred_parent WHERE id=2", "DELETE 1")
    run("INSERT INTO deferred_parent VALUES (3,20)", "INSERT 0 1")
    run("SET CONSTRAINTS delayed_child_fk IMMEDIATE", "SET CONSTRAINTS")
    run("COMMIT", "COMMIT", ready=b"I")

    run("BEGIN", "BEGIN")
    run("SAVEPOINT before_removal", "SAVEPOINT")
    run("DELETE FROM deferred_parent", "DELETE 2")
    run("SET CONSTRAINTS ALL IMMEDIATE", state="23503", ready=b"E")
    run("ROLLBACK TO SAVEPOINT before_removal", "ROLLBACK")
    run("SET CONSTRAINTS ALL IMMEDIATE", "SET CONSTRAINTS")
    run("UPDATE deferred_parent SET code=90 WHERE id=1", state="23503", ready=b"E")
    run("ROLLBACK TO SAVEPOINT before_removal", "ROLLBACK")
    run("DELETE FROM deferred_parent WHERE id=1", "DELETE 1")
    run("DELETE FROM deferred_child WHERE id=1", "DELETE 1")
    run("COMMIT", "COMMIT", ready=b"I")

    run("CREATE TABLE restricted_child(id int PRIMARY KEY, code int REFERENCES deferred_parent(code) "
        "ON DELETE RESTRICT ON UPDATE RESTRICT DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO restricted_child VALUES(1,20)", "INSERT 0 1", ready=b"I")
    run("BEGIN", "BEGIN")
    run("UPDATE deferred_parent SET code=21 WHERE id=3", state=restrict_sqlstate, ready=b"E")
    run("ROLLBACK", "ROLLBACK", ready=b"I")
    run("BEGIN", "BEGIN")
    run("DELETE FROM deferred_parent WHERE id=3", state=restrict_sqlstate, ready=b"E")
    run("ROLLBACK", "ROLLBACK", ready=b"I")

    run("CREATE TABLE deferred_node(id int PRIMARY KEY, pid int REFERENCES deferred_node(id) "
        "DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO deferred_node VALUES(1,1),(2,1)", "INSERT 0 2", ready=b"I")
    run("BEGIN", "BEGIN")
    run("UPDATE deferred_node SET id=3 WHERE id=1", "UPDATE 1")
    run("UPDATE deferred_node SET pid=3 WHERE pid=1", "UPDATE 2")
    run("COMMIT", "COMMIT", ready=b"I")
    run("SELECT id,pid FROM deferred_node ORDER BY id", "SELECT 2",
        [["2", "3"], ["3", "3"]], ready=b"I")

    run("CREATE TABLE computed_parent(id int PRIMARY KEY, base int, "
        "code int GENERATED ALWAYS AS (base) STORED UNIQUE)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE computed_child(id int PRIMARY KEY, code int REFERENCES computed_parent(code) "
        "DEFERRABLE INITIALLY IMMEDIATE)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO computed_parent(id,base) VALUES(1,10)", "INSERT 0 1", ready=b"I")
    run("INSERT INTO computed_child VALUES(1,10)", "INSERT 0 1", ready=b"I")
    run("BEGIN", "BEGIN")
    run("SET CONSTRAINTS ALL DEFERRED", "SET CONSTRAINTS")
    run("UPDATE computed_parent SET base=20 WHERE id=1", "UPDATE 1")
    run("SAVEPOINT after_update", "SAVEPOINT")
    run("ALTER TABLE computed_parent ALTER code SET EXPRESSION AS (base)", state="55006", ready=b"E")
    run("ROLLBACK TO SAVEPOINT after_update", "ROLLBACK")
    run("UPDATE computed_child SET code=20 WHERE id=1", "UPDATE 1")
    run("SET CONSTRAINTS ALL IMMEDIATE", "SET CONSTRAINTS")
    run("COMMIT", "COMMIT", ready=b"I")
    run("SELECT code FROM computed_child", "SELECT 1", [["20"]], ready=b"I")

    run("CREATE TABLE renamed_parent(id int PRIMARY KEY)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE renamed_child(id int PRIMARY KEY, parent_id int, CONSTRAINT rename_fk "
        "FOREIGN KEY(parent_id) REFERENCES renamed_parent(id) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE", ready=b"I")
    run("INSERT INTO renamed_parent VALUES(10)", "INSERT 0 1", ready=b"I")
    run("INSERT INTO renamed_child VALUES(1,10)", "INSERT 0 1", ready=b"I")
    for rename in (
        "ALTER TABLE renamed_parent RENAME TO moved_parent",
        "ALTER TABLE renamed_child RENAME TO moved_child",
        "ALTER TABLE renamed_parent RENAME COLUMN id TO moved_id",
        "ALTER TABLE renamed_child RENAME COLUMN parent_id TO moved_id",
        "ALTER TABLE renamed_child RENAME CONSTRAINT rename_fk TO moved_fk",
    ):
        run("BEGIN", "BEGIN")
        run("UPDATE renamed_parent SET id=20 WHERE id=10", "UPDATE 1")
        run(rename, "ALTER TABLE")
        run("COMMIT", state="23503", ready=b"I")
        run("SELECT id FROM renamed_parent", "SELECT 1", [["10"]], ready=b"I")
        run("SELECT parent_id FROM renamed_child", "SELECT 1", [["10"]], ready=b"I")

    run("BEGIN", "BEGIN")
    run("UPDATE renamed_parent SET id=20 WHERE id=10", "UPDATE 1")
    run("SAVEPOINT pending_rename", "SAVEPOINT")
    run("ALTER TABLE renamed_child RENAME CONSTRAINT rename_fk TO moved_fk", "ALTER TABLE")
    run("SET CONSTRAINTS moved_fk IMMEDIATE", state="23503", ready=b"E")
    run("ROLLBACK TO SAVEPOINT pending_rename", "ROLLBACK")
    run("SET CONSTRAINTS rename_fk IMMEDIATE", state="23503", ready=b"E")
    run("ROLLBACK TO SAVEPOINT pending_rename", "ROLLBACK")
    run("ALTER TABLE renamed_child DROP CONSTRAINT rename_fk", state="55006", ready=b"E")
    run("ROLLBACK", "ROLLBACK", ready=b"I")
    run("BEGIN", "BEGIN")
    run("UPDATE renamed_parent SET id=20 WHERE id=10", "UPDATE 1")
    run("DROP TABLE renamed_child", "DROP TABLE")
    run("COMMIT", "COMMIT", ready=b"I")
    run("SELECT id FROM renamed_parent", "SELECT 1", [["20"]], ready=b"I")

    run("CREATE TABLE lookup_parent(id int PRIMARY KEY, code text UNIQUE)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE lookup_child(id int PRIMARY KEY, code text REFERENCES lookup_parent(code) "
        "DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO lookup_parent VALUES(1,'abcdefghijklmnopqrstA'),(2,''),(3,'short'),(4,NULL)",
        "INSERT 0 4", ready=b"I")
    run("BEGIN", "BEGIN")
    run("INSERT INTO lookup_child VALUES(1,'abcdefghijklmnopqrstA'),(2,''),(3,'short'),(4,NULL)", "INSERT 0 4")
    run("COMMIT", "COMMIT", ready=b"I")
    run("BEGIN", "BEGIN")
    run("UPDATE lookup_child SET code='abcdefghijklmnopqrstB' WHERE id=1", "UPDATE 1")
    run("COMMIT", state="23503", ready=b"I")
    run("BEGIN", "BEGIN")
    run("INSERT INTO lookup_child VALUES(5,'short')", "INSERT 0 1")
    run("SET CONSTRAINTS ALL IMMEDIATE", "SET CONSTRAINTS")
    run("SET CONSTRAINTS ALL DEFERRED", "SET CONSTRAINTS")
    run("DELETE FROM lookup_parent WHERE id=3", "DELETE 1")
    run("COMMIT", state="23503", ready=b"I")
    run("SELECT id,code FROM lookup_child ORDER BY id", "SELECT 4",
        [["1", "abcdefghijklmnopqrstA"], ["2", ""], ["3", "short"], ["4", None]], ready=b"I")


def check_batched_parent_actions(client, runner, sock):
    run = action_runner(client, runner, sock)

    for sql, tag in (
        ("CREATE TABLE batch_parent(id int PRIMARY KEY, a int, b numeric, UNIQUE(a,b))", "CREATE TABLE"),
        ("CREATE TABLE batch_child(id int PRIMARY KEY, a int, b numeric)", "CREATE TABLE"),
        ("INSERT INTO batch_parent VALUES(1,10,1),(2,20,2),(3,30,3)", "INSERT 0 3"),
        ("INSERT INTO batch_child VALUES(1,10,1.00),(2,20,2.00),(3,30,3.00),"
         "(4,70,7.00),(5,20,NULL)", "INSERT 0 5"),
        ("ALTER TABLE batch_child ADD CONSTRAINT batch_fk FOREIGN KEY (a,b) "
         "REFERENCES batch_parent(a,b) DEFERRABLE INITIALLY DEFERRED NOT VALID", "ALTER TABLE"),
    ):
        run(sql, tag, ready=b"I")

    def repair_first_two():
        run("INSERT INTO batch_parent VALUES(4,10,1.000)", "INSERT 0 1")
        run("UPDATE batch_child SET a=120 WHERE id=2", "UPDATE 1")

    run("BEGIN", "BEGIN")
    run("UPDATE batch_parent SET a=a+100", "UPDATE 3")
    run("SAVEPOINT before_repair", "SAVEPOINT")
    repair_first_two()
    run("SET CONSTRAINTS batch_fk IMMEDIATE", state="23503", ready=b"E")
    run("ROLLBACK TO SAVEPOINT before_repair", "ROLLBACK")
    repair_first_two()
    run("DELETE FROM batch_child WHERE id=3", "DELETE 1")
    run("SET CONSTRAINTS batch_fk IMMEDIATE", "SET CONSTRAINTS")
    # Rolling back a successful drain must restore pending parent checks.
    run("ROLLBACK TO SAVEPOINT before_repair", "ROLLBACK")
    run("COMMIT", state="23503", ready=b"I")
    run("SELECT a FROM batch_parent ORDER BY id", "SELECT 3", [["10"], ["20"], ["30"]], ready=b"I")

    run("BEGIN", "BEGIN")
    run("UPDATE batch_parent SET a=a+100", "UPDATE 3")
    run("UPDATE batch_parent SET a=10 WHERE id=1", "UPDATE 1")
    run("UPDATE batch_parent SET a=110 WHERE id=1", "UPDATE 1")
    repair_first_two()
    run("DELETE FROM batch_child WHERE id=3", "DELETE 1")
    run("COMMIT", "COMMIT", ready=b"I")
    run("SELECT id,a FROM batch_child ORDER BY id", "SELECT 4",
        [["1", "10"], ["2", "120"], ["4", "70"], ["5", "20"]], ready=b"I")

    run("CREATE TABLE batch_unique(id int PRIMARY KEY, code int UNIQUE)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE batch_unique_child(id int PRIMARY KEY, code int REFERENCES batch_unique(code) "
        "DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO batch_unique VALUES (1,10),(2,20)", "INSERT 0 2", ready=b"I")
    run("INSERT INTO batch_unique_child VALUES (1,10),(2,20)", "INSERT 0 2", ready=b"I")
    for repair in (False, True):
        run("BEGIN", "BEGIN")
        run("UPDATE batch_unique SET code=code+100", "UPDATE 2")
        run("INSERT INTO batch_unique VALUES (3,10)", "INSERT 0 1")
        if repair:
            run("UPDATE batch_unique_child SET code=120 WHERE id=2", "UPDATE 1")
            run("COMMIT", "COMMIT", ready=b"I")
        else:
            run("COMMIT", state="23503", ready=b"I")
    run("SELECT code FROM batch_unique_child ORDER BY id", "SELECT 2", [["10"], ["120"]], ready=b"I")

    run("CREATE TABLE batch_pk(id int PRIMARY KEY)", "CREATE TABLE", ready=b"I")
    run("CREATE TABLE batch_pk_child(id int PRIMARY KEY, parent int, CONSTRAINT first_fk "
        "FOREIGN KEY(parent) REFERENCES batch_pk DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO batch_pk VALUES (10),(20),(30)", "INSERT 0 3", ready=b"I")
    run("INSERT INTO batch_pk_child VALUES (1,10),(2,20),(3,NULL)", "INSERT 0 3", ready=b"I")
    for repair in (False, True):
        run("BEGIN", "BEGIN")
        run("DELETE FROM batch_pk", "DELETE 3")
        run("INSERT INTO batch_pk VALUES (10)", "INSERT 0 1")
        if repair:
            run("DELETE FROM batch_pk_child WHERE id=2", "DELETE 1")
            run("COMMIT", "COMMIT", ready=b"I")
        else:
            run("COMMIT", state="23503", ready=b"I")
    run("SELECT id FROM batch_pk ORDER BY id", "SELECT 1", [["10"]], ready=b"I")

    run("CREATE TABLE batch_second_child(parent int, CONSTRAINT second_fk FOREIGN KEY(parent) "
        "REFERENCES batch_pk(id) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO batch_pk VALUES(20)", "INSERT 0 1", ready=b"I")
    run("INSERT INTO batch_second_child VALUES(20)", "INSERT 0 1", ready=b"I")
    run("BEGIN", "BEGIN")
    run("DELETE FROM batch_pk", "DELETE 2")
    run("DELETE FROM batch_pk_child WHERE parent=10", "DELETE 1")
    run("SET CONSTRAINTS first_fk IMMEDIATE", "SET CONSTRAINTS")
    run("COMMIT", state="23503", ready=b"I")
    run("SELECT id FROM batch_pk ORDER BY id", "SELECT 2", [["10"], ["20"]], ready=b"I")

    run("CREATE TABLE batch_self(id int PRIMARY KEY, code int UNIQUE, parent int "
        "REFERENCES batch_self(code) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE", ready=b"I")
    run("INSERT INTO batch_self VALUES(1,10,NULL),(2,20,10),(3,30,20)", "INSERT 0 3", ready=b"I")
    run("BEGIN", "BEGIN")
    run("DELETE FROM batch_self WHERE id<=2", "DELETE 2")
    run("COMMIT", state="23503", ready=b"I")
    run("DELETE FROM batch_self", "DELETE 3", ready=b"I")


def check_reference_race(client, runner, parent, child):
    def run(sock, sql, *, tag=None, state=None, ready=b"I", rows=None):
        messages = client.simple_query(sock, sql)
        actual_rows, actual_state, _, _, _ = runner.decode_wire_result(messages)
        assert actual_state == state and messages[-1] == (b"Z", ready), (sql, messages)
        if tag is not None:
            assert (b"C", tag.encode() + b"\0") in messages, (sql, messages)
        if rows is not None:
            assert actual_rows == rows, (sql, actual_rows, rows)

    run(parent, "CREATE TABLE race_parent(id int PRIMARY KEY, code int UNIQUE)", tag="CREATE TABLE")
    run(parent, "CREATE TABLE race_child(id int PRIMARY KEY, code int REFERENCES race_parent(code) "
        "DEFERRABLE INITIALLY DEFERRED)", tag="CREATE TABLE")
    run(parent, "INSERT INTO race_parent VALUES(1,10),(2,20)", tag="INSERT 0 2")
    for sock in (parent, child):
        run(sock, "SET lock_timeout='200ms'", tag="SET")

    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(parent, "UPDATE race_parent SET code=11 WHERE id=1", tag="UPDATE 1", ready=b"T")
    run(child, "INSERT INTO race_child VALUES(1,10)", state="55P03", ready=b"E")
    run(parent, "COMMIT", tag="COMMIT")
    run(child, "ROLLBACK", tag="ROLLBACK")

    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_child VALUES(2,20)", tag="INSERT 0 1", ready=b"T")
    run(parent, "UPDATE race_parent SET code=21 WHERE id=2", state="55P03", ready=b"E")
    run(parent, "ROLLBACK", tag="ROLLBACK")
    run(child, "COMMIT", tag="COMMIT")

    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(parent, "UPDATE race_parent SET code=12 WHERE id=1", tag="UPDATE 1", ready=b"T")
    run(child, "INSERT INTO race_child VALUES(3,11)", tag="INSERT 0 1", ready=b"T")
    run(parent, "COMMIT", tag="COMMIT")
    run(child, "COMMIT", state="23503")
    run(parent, "SELECT id,code FROM race_child ORDER BY id", tag="SELECT 1", rows=[["2", "20"]])

    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(parent, "UPDATE race_parent SET code=13 WHERE id=1", tag="UPDATE 1", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_child VALUES(4,20)", tag="INSERT 0 1", ready=b"T")
    run(child, "COMMIT", tag="COMMIT")
    run(parent, "COMMIT", tag="COMMIT")

    run(parent, "CREATE TABLE race_node(id int PRIMARY KEY, pid int REFERENCES race_node(id) "
        "DEFERRABLE INITIALLY DEFERRED)", tag="CREATE TABLE")
    run(parent, "INSERT INTO race_node VALUES(1,NULL)", tag="INSERT 0 1")
    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_node VALUES(2,1)", tag="INSERT 0 1", ready=b"T")
    run(parent, "UPDATE race_node SET id=3 WHERE id=1", state="55P03", ready=b"E")
    run(parent, "ROLLBACK", tag="ROLLBACK")
    run(child, "COMMIT", tag="COMMIT")
    run(parent, "SELECT id,pid FROM race_node ORDER BY id", tag="SELECT 2", rows=[["1", None], ["2", "1"]])

    run(parent, "CREATE TABLE race_codes(region int, code text, PRIMARY KEY(region,code))", tag="CREATE TABLE")
    run(parent, "CREATE TABLE race_addresses(id int PRIMARY KEY, code text, region int, "
        "FOREIGN KEY(code,region) REFERENCES race_codes(code,region) DEFERRABLE INITIALLY DEFERRED)",
        tag="CREATE TABLE")
    run(parent, "INSERT INTO race_codes VALUES(1,'east'),(2,'east')", tag="INSERT 0 2")
    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(parent, "UPDATE race_codes SET region=3 WHERE region=1", tag="UPDATE 1", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_addresses VALUES(1,'east',2)", tag="INSERT 0 1", ready=b"T")
    run(child, "COMMIT", tag="COMMIT")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_addresses VALUES(2,'east',1)", state="55P03", ready=b"E")
    run(child, "ROLLBACK", tag="ROLLBACK")
    run(parent, "COMMIT", tag="COMMIT")
    run(parent, "SELECT id FROM race_addresses", tag="SELECT 1", rows=[["1"]])

    run(parent, "CREATE TABLE race_decimal(id int PRIMARY KEY, code numeric UNIQUE)", tag="CREATE TABLE")
    run(parent, "CREATE TABLE race_decimal_child(id int PRIMARY KEY, code numeric REFERENCES "
        "race_decimal(code) DEFERRABLE INITIALLY DEFERRED)", tag="CREATE TABLE")
    run(parent, "INSERT INTO race_decimal VALUES(1,10.000)", tag="INSERT 0 1")
    run(parent, "BEGIN", tag="BEGIN", ready=b"T")
    run(parent, "DELETE FROM race_decimal WHERE id=1", tag="DELETE 1", ready=b"T")
    run(child, "BEGIN", tag="BEGIN", ready=b"T")
    run(child, "SET CONSTRAINTS ALL IMMEDIATE", tag="SET CONSTRAINTS", ready=b"T")
    run(child, "INSERT INTO race_decimal_child VALUES(1,10.00)", state="55P03", ready=b"E")
    run(child, "ROLLBACK", tag="ROLLBACK")
    run(parent, "COMMIT", tag="COMMIT")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "autocommit_deferred_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def extended(sql):
        parse = b"\0" + sql.encode() + b"\0" + struct.pack("!H", 0)
        bind = b"\0\0" + struct.pack("!HHH", 0, 0, 0)
        execute = b"\0" + struct.pack("!I", 0)
        server["sock"].sendall(client.typed(b"P", parse) + client.typed(b"B", bind) +
                               client.typed(b"E", execute) + client.typed(b"S"))
        return client.read_until_ready(server["sock"])

    def query(sql, expected=None, ready=b"I", transport=None):
        messages = transport(sql) if transport else client.simple_query(server["sock"], sql)
        rows, state, message, _, _ = runner.decode_wire_result(messages)
        assert state is None, (sql, state, message)
        assert messages[-1] == (b"Z", ready), (sql, messages[-1])
        if expected is not None:
            assert rows == expected, (sql, rows, expected)

    def error(sql, expected, ready=b"I", transport=None, expected_rows=None):
        messages = transport(sql) if transport else client.simple_query(server["sock"], sql)
        rows, state, message, _, _ = runner.decode_wire_result(messages)
        assert rows == (expected_rows or []) and state == expected, (sql, rows, state, message)
        assert messages[-1] == (b"Z", ready), (sql, messages[-1])
        # Extended Execute can complete before Sync triggers the deferred
        # check. PG18.6 then sends CommandComplete followed by ErrorResponse.
        assert any(kind == b"C" for kind, _ in messages) == bool(transport), (sql, messages)

    try:
        query("CREATE TABLE auto_parent(id INT PRIMARY KEY);")
        query("INSERT INTO auto_parent VALUES(1);")
        query("CREATE TABLE auto_child(id INT PRIMARY KEY,pid INT,CONSTRAINT auto_fk FOREIGN KEY(pid) REFERENCES auto_parent(id) DEFERRABLE INITIALLY DEFERRED);")
        for transport in (None, extended):
            error("INSERT INTO auto_child VALUES(1,999);", "23503", transport=transport)
            query("SELECT id,pid FROM auto_child;", [], transport=transport)
            query("INSERT INTO auto_child VALUES(1,1);", transport=transport)
            error("UPDATE auto_child SET pid=999;", "23503", transport=transport)
            query("SELECT id,pid FROM auto_child;", [["1", "1"]], transport=transport)
            error("INSERT INTO auto_child VALUES(2,1),(3,999);", "23503", transport=transport)
            query("SELECT id FROM auto_child;", [["1"]], transport=transport)
            query("DELETE FROM auto_child;", transport=transport)
        query("CREATE TABLE auto_unique(id INT PRIMARY KEY,code INT,CONSTRAINT auto_unique_key UNIQUE(code) DEFERRABLE INITIALLY DEFERRED);")
        query("INSERT INTO auto_unique VALUES(1,7);")
        error("INSERT INTO auto_unique VALUES(2,7);", "23505")
        query("SELECT id,code FROM auto_unique;", [["1", "7"]])
        error("INSERT INTO auto_unique VALUES(2,8),(3,8) RETURNING id;", "23505", transport=extended, expected_rows=[["2"], ["3"]])
        query("SELECT id,code FROM auto_unique;", [["1", "7"]])
        query("BEGIN;", ready=b"T")
        query("SAVEPOINT auto_sp;", ready=b"T")
        query("INSERT INTO auto_child VALUES(1,999);", ready=b"T")
        error("SET CONSTRAINTS auto_fk IMMEDIATE;", "23503", b"E")
        error("SELECT id FROM auto_child;", "25P02", b"E")
        query("ROLLBACK TO SAVEPOINT auto_sp;", ready=b"T")
        query("SELECT id FROM auto_child;", [], b"T")
        query("COMMIT;")
        check_referenced_actions(client, runner, server["sock"])
        check_batched_parent_actions(client, runner, server["sock"])
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as peer:
            client.startup(peer, "alice", "info")
            check_reference_race(client, runner, server["sock"], peer)
        exclusion_spec = importlib.util.spec_from_file_location(
            "exclusion_sqlstate", root / "tests/compat/exclusion_violation_sqlstate.py")
        exclusion = importlib.util.module_from_spec(exclusion_spec)
        exclusion_spec.loader.exec_module(exclusion)
        exclusion.run(client, runner, server["sock"])
        command_spec = importlib.util.spec_from_file_location(
            "exclusion_command", root / "tests/compat/exclusion_command_visibility.py")
        command = importlib.util.module_from_spec(command_spec)
        command_spec.loader.exec_module(command)
        command.run(client, runner, server["sock"])
        print("[AUTOCOMMIT DEFERRED CONSTRAINT PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
