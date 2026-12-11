#!/usr/bin/env python3
"""Check inherited MERGE inputs, complete integer keys, and statement recovery."""

from contextlib import closing
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from merge_protocol_e2e_test import checked_queries, wait_for_merge_row_lock
from session_setting_functions_protocol_e2e_test import Wire


def check_inherited_source(client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE inventory_feed(region smallint, sku bigint, units int)", tag="CREATE TABLE")
    check("CREATE TABLE incoming_east(note text) INHERITS(inventory_feed)", tag="CREATE TABLE")
    check("CREATE TABLE incoming_west() INHERITS(inventory_feed)", tag="CREATE TABLE")
    check("CREATE TABLE incoming_joint() INHERITS(incoming_east,incoming_west)", tag="CREATE TABLE")
    check("CREATE TABLE inventory(region smallint, sku bigint, units int CHECK(units>=0), "
          "PRIMARY KEY(region,sku))", tag="CREATE TABLE")
    check("INSERT INTO inventory_feed VALUES(1,11,5)", tag="INSERT 0 1")
    check("INSERT INTO incoming_east(region,sku,units,note) VALUES(1,12,7,'extra')", tag="INSERT 0 1")
    check("INSERT INTO incoming_joint(region,sku,units) VALUES(2,12,9)", tag="INSERT 0 1")
    check("INSERT INTO inventory VALUES(1,12,3)", tag="INSERT 0 1")
    merge = ("MERGE INTO inventory t USING inventory_feed * AS s(zone,code,delta) "
             "ON t.region=s.zone AND t.sku=s.code "
             "WHEN MATCHED THEN UPDATE SET units=t.units+s.delta "
             "WHEN NOT MATCHED THEN INSERT VALUES(s.zone,s.code,s.delta)")
    check(merge + " RETURNING merge_action() AS action,s.*",
          rows=[("INSERT", "1", "11", "5"), ("UPDATE", "1", "12", "7"), ("INSERT", "2", "12", "9")],
          names=("action", "zone", "code", "delta"), types=(25, 21, 20, 23), tag="MERGE 3")
    check("MERGE INTO inventory t USING ONLY (inventory_feed) s ON t.region=s.region AND t.sku=s.sku "
          "WHEN MATCHED THEN UPDATE SET units=s.units+1 RETURNING s.sku,t.units",
          rows=[("11", "6")], names=("sku", "units"), types=(20, 23), tag="MERGE 1")

    oid = client.data_row_values(client.simple_query(sock, "SELECT 'inventory_feed'::regclass::oid"))[0][0]
    inherited_oid = int(oid)
    wire = Wire(client, sock, extended=True)
    command = ("MERGE INTO inventory t USING inventory_feed s ON t.region=s.region AND t.sku=s.sku "
               "WHEN MATCHED THEN UPDATE SET units=t.units RETURNING s.sku,s.units")
    statement = b"inheritance_merge"
    described = wire.exchange(wire.parse(command, statement) + wire.packet(b"D", b"S" + statement + b"\0") +
                              wire.packet(b"S"))
    expected = [(b"sku", inherited_oid, 2, 20, 8, -1, 0), (b"units", inherited_oid, 3, 23, 4, -1, 0)]
    assert client.row_description_fields(described) == expected, described
    executed = wire.exchange(wire.bind(statement, result_format=1) + wire.describe_portal() +
                              wire.execute() + wire.packet(b"S"))
    assert client.row_description_fields(executed) == [field[:-1] + (1,) for field in expected], executed
    assert sorted(map(tuple, client.data_row_values(executed))) == sorted(
        (struct.pack("!q", key), struct.pack("!i", units)) for key, units in [(11, 5), (12, 7), (12, 9)])
    assert executed[-2:] == [(b"C", b"MERGE 3\0"), (b"Z", b"I")], executed

    check("CREATE ROLE feed_reader", tag="CREATE ROLE")
    check("GRANT SELECT ON inventory_feed TO feed_reader", tag="GRANT")
    check("GRANT SELECT, UPDATE ON inventory TO feed_reader", tag="GRANT")
    check("SET ROLE feed_reader", tag="SET")
    check(command, rows=[("11", "5"), ("12", "7"), ("12", "9")],
          names=("sku", "units"), types=(20, 23), tag="MERGE 3")
    check("RESET ROLE", tag="RESET")
    check("SELECT sku FROM inventory ORDER BY sku", rows=[("11",), ("12",), ("12",)],
          names=("sku",), types=(20,), tag="SELECT 3")
    return merge


def check_composite_matching(client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE quotes(id int, region smallint, sku bigint, lane int, price int)", tag="CREATE TABLE")
    check("INSERT INTO quotes VALUES (1,4,9007199254740993,1,6),(2,4,9007199254740992,1,5),"
          "(3,4,9007199254740993,2,4),(4,4,NULL,1,3),(5,NULL,1,1,2),(6,4,9007199254740993,1,1)",
          tag="INSERT 0 6")
    check("MERGE INTO quotes t USING "
          "(VALUES (4,9007199254740993,1,40),(4,9223372036854775807,2,90),(4,NULL,1,80)) s(r,k,l,p) "
          "ON s.r=t.region AND (t.sku=s.k AND s.l=t.lane) "
          "WHEN MATCHED THEN UPDATE SET price=s.p "
          "WHEN NOT MATCHED BY TARGET AND s.k IS NOT NULL THEN INSERT VALUES(7,s.r,s.k,s.l,s.p) "
          "WHEN NOT MATCHED BY SOURCE AND t.sku IS NULL THEN DELETE RETURNING merge_action() AS action,t.id,t.price",
          rows=[("UPDATE", "1", "40"), ("UPDATE", "6", "40"), ("INSERT", "7", "90"), ("DELETE", "4", "3")],
          names=("action", "id", "price"), types=(25, 23, 23), tag="MERGE 4")
    check("SELECT id,price FROM quotes ORDER BY id",
          rows=[("1", "40"), ("2", "5"), ("3", "4"), ("5", "2"), ("6", "40"), ("7", "90")],
          names=("id", "price"), types=(23, 23), tag="SELECT 6")
    check("MERGE INTO quotes t USING (VALUES (4,9007199254740992,1),(4,9007199254740992,1)) s(r,k,l) "
          "ON t.region=s.r AND t.sku=s.k AND t.lane=s.l WHEN MATCHED THEN DELETE", state="21000")
    check("SELECT price FROM quotes WHERE id=2", rows=[("5",)], names=("price",), types=(23,), tag="SELECT 1")


def check_composite_recheck(client, writer, waiter, reference):
    write = checked_queries(runner, client, writer)
    wait = Wire(client, waiter)
    pid = None
    if reference:
        pid = int(client.data_row_values(client.simple_query(waiter, "SELECT pg_backend_pid()"))[0][0])
    write("CREATE TABLE moving_stock(id int PRIMARY KEY, warehouse int, sku bigint, units int)", tag="CREATE TABLE")
    write("INSERT INTO moving_stock VALUES (1,7,1,10),(2,7,2,20)", tag="INSERT 0 2")
    wait.command("SET lock_timeout=8000", "SET")
    write("BEGIN", tag="BEGIN", ready=b"T")
    write("UPDATE moving_stock SET sku=3 WHERE id=1", tag="UPDATE 1", ready=b"T")
    query = ("MERGE INTO moving_stock t USING (VALUES (101,7,1,11),(102,7,2,22)) s(id,wh,sku,n) "
             "ON t.warehouse=s.wh AND t.sku=s.sku WHEN MATCHED THEN UPDATE SET units=s.n "
             "WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.wh,s.sku,s.n)")
    waiter.sendall(wait.packet(b"Q", query.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer, waiter, "moving_stock", pid)
    write("COMMIT", tag="COMMIT")
    wait.check(query, client.read_until_ready(waiter), tag="MERGE 2")
    write("SELECT id,sku,units FROM moving_stock ORDER BY id",
          rows=[("1", "3", "10"), ("2", "2", "22"), ("101", "1", "11")],
          names=("id", "sku", "units"), types=(23, 20, 23), tag="SELECT 3")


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
        merge = check_inherited_source(client, sock)
        check_composite_matching(client, sock)
        with closing(connect()) as peer:
            check_composite_recheck(client, sock, peer, reference)
        check = checked_queries(runner, client, sock)
        if server:
            check("ALTER TABLE incoming_joint ENABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
            check(merge, state="0A000")
            check("ALTER TABLE incoming_joint DISABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
        check("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        check("SELECT sku FROM inventory WHERE sku=13", names=("sku",), types=(20,), tag="SELECT 0", ready=b"T")
        with closing(connect()) as peer:
            checked_queries(runner, client, peer)("INSERT INTO incoming_west VALUES(2,13,4)", tag="INSERT 0 1")
        check(merge, tag="MERGE 3", ready=b"T")
        check("ROLLBACK", tag="ROLLBACK")
        check(merge, tag="MERGE 4")
        check("BEGIN", tag="BEGIN", ready=b"T")
        check("SAVEPOINT before_bad_row", tag="SAVEPOINT", ready=b"T")
        check("INSERT INTO incoming_west VALUES(2,14,-99)", tag="INSERT 0 1", ready=b"T")
        check(merge, state="23514", ready=b"E")
        check("ROLLBACK TO before_bad_row", tag="ROLLBACK", ready=b"T")
        check("SELECT region,sku,units FROM inventory ORDER BY region,sku",
              rows=[("1", "11", "11"), ("1", "12", "17"), ("2", "12", "18"), ("2", "13", "4")],
              names=("region", "sku", "units"), types=(21, 20, 23), tag="SELECT 4", ready=b"T")
        check(merge, tag="MERGE 4", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            check = checked_queries(runner, client, sock)
        else:
            check("ROLLBACK", tag="ROLLBACK")
        check("SELECT region,sku,units FROM inventory ORDER BY region,sku",
              rows=[("1", "11", "11"), ("1", "12", "17"), ("2", "12", "18"), ("2", "13", "4")],
              names=("region", "sku", "units"), types=(21, 20, 23), tag="SELECT 4")
        check(merge, tag="MERGE 4")
        print(f"Inherited-source and composite-key MERGE checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
