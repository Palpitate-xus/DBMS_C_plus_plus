#!/usr/bin/env python3
"""Check that MERGE modifies the physical table of each inherited target row."""

from contextlib import closing
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import checked_queries, wait_for_merge_row_lock
from session_setting_functions_protocol_e2e_test import Wire


def mutations(client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE stock(id int PRIMARY KEY,qty int DEFAULT 10,"
          "score int GENERATED ALWAYS AS (qty*2) VIRTUAL)", tag="CREATE TABLE")
    check("CREATE TABLE remote(note text, CHECK(qty<100)) INHERITS(stock)", tag="CREATE TABLE")
    check("CREATE TABLE central() INHERITS(stock)", tag="CREATE TABLE")
    check("CREATE TABLE shared_stock() INHERITS(remote,central)", tag="CREATE TABLE")
    check("ALTER TABLE remote ALTER COLUMN qty SET DEFAULT 20", tag="ALTER TABLE")
    check("INSERT INTO stock(id,qty) VALUES(1,1)", tag="INSERT 0 1")
    check("INSERT INTO remote(id,qty,note) VALUES(2,2,'kept'),(3,3,'remove')", tag="INSERT 0 2")
    check("INSERT INTO shared_stock(id,qty,note) VALUES(5,5,'one descendant')", tag="INSERT 0 1")
    merge = "MERGE INTO stock t USING "
    check(merge + "(VALUES(1),(2),(4),(5)) s(k) ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=DEFAULT "
          "WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN INSERT(id) VALUES(s.k) "
          "RETURNING merge_action() AS action,t.id,old.qty AS before,new.qty AS after,t.score,s.k",
          rows=[("UPDATE", "1", "1", "10", "20", "1"), ("UPDATE", "2", "2", "10", "20", "2"),
                ("DELETE", "3", "3", None, "6", None), ("INSERT", "4", None, "10", "20", "4"),
                ("UPDATE", "5", "5", "10", "20", "5")],
          names=("action", "id", "before", "after", "score", "k"), types=(25, 23, 23, 23, 23, 23), tag="MERGE 5")
    check("SELECT id,qty FROM ONLY stock ORDER BY id", rows=[("1", "10"), ("4", "10")],
          names=("id", "qty"), types=(23, 23), tag="SELECT 2")
    check("SELECT id,qty,note FROM ONLY remote", rows=[("2", "10", "kept")],
          names=("id", "qty", "note"), types=(23, 23, 25), tag="SELECT 1")
    check("SELECT id,qty,note FROM ONLY shared_stock", rows=[("5", "10", "one descendant")],
          names=("id", "qty", "note"), types=(23, 23, 25), tag="SELECT 1")
    check("MERGE INTO ONLY (stock) t USING (VALUES(2)) s(k) ON t.id=s.k "
          "WHEN MATCHED THEN UPDATE SET qty=99 WHEN NOT MATCHED THEN INSERT(id,qty) VALUES(s.k,7) "
          "RETURNING t.id,t.qty", rows=[("2", "7")], names=("id", "qty"), types=(23, 23), tag="MERGE 1")
    check("MERGE INTO stock * t USING (VALUES(2)) s(k) ON t.id=s.k "
          "WHEN MATCHED THEN UPDATE SET qty=t.qty+1 RETURNING t.id,t.qty",
          rows=[("2", "8"), ("2", "11")], names=("id", "qty"), types=(23, 23), tag="MERGE 2")

    wire = Wire(client, sock, extended=True)
    command = (merge + "(VALUES($1::int)) s(k) ON t.id=s.k "
               "WHEN MATCHED THEN UPDATE SET qty=t.qty RETURNING t.id,t.qty")
    statement = b"merge_inherited_target"
    oid = int(client.data_row_values(client.simple_query(sock, "SELECT 'stock'::regclass::oid"))[0][0])
    described = wire.exchange(wire.parse(command, statement, (23,)) +
                              wire.packet(b"D", b"S" + statement + b"\0") + wire.packet(b"S"))
    fields = [(b"id", oid, 1, 23, 4, -1, 0), (b"qty", oid, 2, 23, 4, -1, 0)]
    assert client.row_description_fields(described) == fields, described
    executed = wire.exchange(wire.bind(statement, (struct.pack("!i", 2),), result_format=1, input_formats=(1,)) +
                              wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert client.row_description_fields(executed) == [field[:-1] + (1,) for field in fields], executed
    assert sorted(client.data_row_values(executed)) == [[struct.pack("!i", 2), struct.pack("!i", qty)]
                                                       for qty in (8, 11)], executed
    assert executed[-2:] == [(b"C", b"MERGE 2\0"), (b"Z", b"I")], executed

    check("CREATE ROLE stock_editor", tag="CREATE ROLE")
    check("GRANT SELECT,UPDATE ON stock TO stock_editor", tag="GRANT")
    check("SET ROLE stock_editor", tag="SET")
    check(merge + "(VALUES(2)) s(k) ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=qty+1",
          tag="MERGE 2")
    check("RESET ROLE", tag="RESET")
    check(merge + "(VALUES(2),(2)) s(k) ON t.id=s.k WHEN MATCHED THEN DELETE", state="21000")
    return merge


def concurrent_child(client, writer, reader, reference):
    write = checked_queries(runner, client, writer)
    wait = Wire(client, reader)
    pid = int(client.data_row_values(client.simple_query(reader, "SELECT pg_backend_pid()"))[0][0]) if reference else None
    write("CREATE TABLE moving(id int, quantity int)", tag="CREATE TABLE")
    write("CREATE TABLE moving_child() INHERITS(moving)", tag="CREATE TABLE")
    write("INSERT INTO moving_child VALUES(1,4)", tag="INSERT 0 1")
    wait.command("SET lock_timeout=8000", "SET")
    write("BEGIN", tag="BEGIN", ready=b"T")
    write("UPDATE moving_child SET id=3 WHERE id=1", tag="UPDATE 1", ready=b"T")
    sql = ("MERGE INTO moving t USING (VALUES(1,11)) s(k,v) ON t.id=s.k "
           "WHEN MATCHED THEN UPDATE SET quantity=s.v WHEN NOT MATCHED THEN INSERT VALUES(s.k,s.v)")
    reader.sendall(wait.packet(b"Q", sql.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer, reader, "moving_child", pid)
    write("COMMIT", tag="COMMIT")
    wait.check(sql, client.read_until_ready(reader), tag="MERGE 1")
    write("SELECT id,quantity FROM ONLY moving", rows=[("1", "11")],
          names=("id", "quantity"), types=(23, 23), tag="SELECT 1")
    write("SELECT id,quantity FROM ONLY moving_child", rows=[("3", "4")],
          names=("id", "quantity"), types=(23, 23), tag="SELECT 1")


def generated_columns(client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE formula_parent(k int,n int,v int GENERATED ALWAYS AS(n*2) VIRTUAL, "
          "saved int GENERATED ALWAYS AS(n*3) STORED)", tag="CREATE TABLE")
    check("CREATE TABLE formula_child(v int GENERATED ALWAYS AS(n*4) VIRTUAL, "
          "saved int GENERATED ALWAYS AS(n*5) STORED) INHERITS(formula_parent)", tag="CREATE TABLE")
    check("INSERT INTO formula_child(k,n) VALUES(1,3)", tag="INSERT 0 1")
    check("MERGE INTO formula_parent t USING (VALUES(6)) s(v) ON t.v=s.v WHEN MATCHED THEN UPDATE SET n=4 "
          "RETURNING old.v AS before,new.v AS after,old.saved AS was_stored,new.saved AS now_stored",
          rows=[("6", "8", "15", "20")], names=("before", "after", "was_stored", "now_stored"),
          types=(23, 23, 23, 23), tag="MERGE 1")
    check("SELECT k,n,v,saved FROM ONLY formula_child", rows=[("1", "4", "16", "20")],
          names=("k", "n", "v", "saved"), types=(23, 23, 23, 23), tag="SELECT 1")


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
    else:
        server = runner.start_ours(client)
        host, port = "127.0.0.1", server["port"]

    def connect():
        connection = socket.create_connection((host, port), timeout=runner.wire_timeout())
        if reference:
            client.startup_reference(connection, user, database, password)
        else:
            client.startup(connection, "alice", "info")
        return connection

    sock = connect() if reference else server["sock"]
    try:
        if reference:
            runner.verify_reference_version(client, sock)
        merge = mutations(client, sock)
        generated_columns(client, sock)
        with closing(connect()) as peer:
            concurrent_child(client, sock, peer, reference)
        check = checked_queries(runner, client, sock)
        if server:
            check("ALTER TABLE remote ENABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
            check(merge + "(VALUES(2)) s(k) ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=30", state="0A000")
            check("ALTER TABLE remote DISABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
        check("BEGIN", tag="BEGIN", ready=b"T")
        check("SAVEPOINT before_merge", tag="SAVEPOINT", ready=b"T")
        updates = merge + "(VALUES(1,40),(2,120)) s(k,v) ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=s.v"
        check(updates, state="23514", ready=b"E")
        check("ROLLBACK TO before_merge", tag="ROLLBACK", ready=b"T")
        values = "SELECT id,qty FROM stock ORDER BY id,qty"
        expected = [("1", "10"), ("2", "9"), ("2", "12"), ("4", "10"), ("5", "10")]
        check(values, rows=expected, names=("id", "qty"), types=(23, 23), tag="SELECT 5", ready=b"T")
        pending = merge + "(VALUES(2),(6)) s(k) ON t.id=s.k WHEN MATCHED THEN DELETE " \
            "WHEN NOT MATCHED THEN INSERT(id,qty) VALUES(s.k,8)"
        check(pending, tag="MERGE 3", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            check = checked_queries(runner, client, sock)
        else:
            check("ROLLBACK", tag="ROLLBACK")
        check(values, rows=expected, names=("id", "qty"), types=(23, 23), tag="SELECT 5")
        check(pending, tag="MERGE 3")
        check(values, rows=[("1", "10"), ("4", "10"), ("5", "10"), ("6", "8")],
              names=("id", "qty"), types=(23, 23), tag="SELECT 4")
        print(f"Inherited MERGE target checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
