#!/usr/bin/env python3
"""Check publication membership from the editing connection and a second client."""

from functools import partial
from pathlib import Path
import os
import socket
import struct

from session_setting_functions_protocol_e2e_test import Wire, runner
from unique_update_batch_protocol_e2e_test import check_query


def check_membership_transactions(client, runner, owner, peer):
    write = partial(check_query, client, runner, owner)
    decide = partial(check_query, client, runner, peer)
    for table in ("sales", "returns", "fees"):
        write(f"CREATE TABLE {table} (id integer PRIMARY KEY)", "CREATE TABLE")
    write("CREATE PUBLICATION sales_feed FOR TABLE sales", "CREATE PUBLICATION")
    sql = ("SELECT tablename FROM pg_catalog.pg_publication_tables "
           "WHERE pubname='sales_feed' ORDER BY tablename")

    def members(sock, expected, ready=b"I"):
        for extended in (False, True):
            Wire(client, sock, extended).query(
                sql, rows=[(name,) for name in expected], tag=f"SELECT {len(expected)}",
                fields=[("tablename", 19)], ready=ready)

    original = ["sales"]
    both = ["returns", "sales"]
    members(peer, original)
    write("BEGIN", "BEGIN", ready=b"T")
    write("ALTER PUBLICATION sales_feed ADD TABLE returns", "ALTER PUBLICATION", ready=b"T")
    members(peer, original)
    members(owner, both, b"T")
    write("SAVEPOINT before_fee", "SAVEPOINT", ready=b"T")
    write("ALTER PUBLICATION sales_feed ADD TABLE fees", "ALTER PUBLICATION", ready=b"T")
    members(owner, ["fees", *both], b"T")
    members(peer, original)
    write("ROLLBACK TO before_fee", "ROLLBACK", ready=b"T")
    members(owner, both, b"T")
    write("ROLLBACK", "ROLLBACK")
    members(peer, original)

    for command in ("ROLLBACK", "COMMIT"):
        write("BEGIN", "BEGIN", ready=b"T")
        write("ALTER PUBLICATION sales_feed ADD TABLE returns", "ALTER PUBLICATION", ready=b"T")
        write("PREPARE TRANSACTION 'sales_feed_edit'", "PREPARE TRANSACTION")
        members(owner, original)
        members(peer, original)
        decide(f"{command} PREPARED 'sales_feed_edit'", f"{command} PREPARED")
        members(peer, both if command == "COMMIT" else original)

    write("BEGIN", "BEGIN", ready=b"T")
    write("ALTER PUBLICATION sales_feed DROP TABLE returns", "ALTER PUBLICATION", ready=b"T")
    members(owner, original, b"T")
    members(peer, both)
    write("COMMIT", "COMMIT")
    members(peer, original)


def check_membership_snapshots(client, runner, owner, peer):
    write = partial(check_query, client, runner, owner)
    read = partial(check_query, client, runner, peer)
    write("CREATE TABLE invoices(id int PRIMARY KEY)", "CREATE TABLE")
    write("CREATE TABLE credits(id int PRIMARY KEY)", "CREATE TABLE")
    write("CREATE PUBLICATION audit_feed FOR TABLE invoices", "CREATE PUBLICATION")
    sql = ("SELECT tablename FROM pg_catalog.pg_publication_tables "
           "WHERE pubname='audit_feed' ORDER BY tablename")
    for isolation in ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"):
        read(f"BEGIN ISOLATION LEVEL {isolation}", "BEGIN", ready=b"T")
        read(sql, "SELECT 1", [("invoices",)], ready=b"T")
        write("ALTER PUBLICATION audit_feed ADD TABLE credits", "ALTER PUBLICATION")
        for extended in (False, True):
            expected = ["credits", "invoices"]
            Wire(client, peer, extended).query(sql, rows=[(n,) for n in expected],
                                               tag=f"SELECT {len(expected)}", ready=b"T")
        read("COMMIT", "COMMIT")
        read(sql, "SELECT 2", [("credits",), ("invoices",)])
        write("ALTER PUBLICATION audit_feed DROP TABLE credits", "ALTER PUBLICATION")


def check_column_names(client, server_socket):
    write = partial(check_query, client, runner, server_socket)
    write('CREATE SCHEMA east', 'CREATE SCHEMA')
    write('CREATE TABLE public.orders(id int, "NULL" text, "ord,n" int, '
          'qty int GENERATED ALWAYS AS(id+1) STORED)', 'CREATE TABLE')
    write('CREATE TABLE east.orders("a b" int, id int)', 'CREATE TABLE')
    write('CREATE TEMP TABLE scratch(id int)', 'CREATE TABLE')
    write('CREATE UNLOGGED TABLE staging(id int)', 'CREATE TABLE')
    write('CREATE VIEW order_ids AS SELECT id FROM public.orders', 'CREATE VIEW')
    write('CREATE PUBLICATION paired FOR TABLE public.orders,east.orders', 'CREATE PUBLICATION')
    write('CREATE PUBLICATION east_audit FOR TABLE east.orders', 'CREATE PUBLICATION')
    write('CREATE PUBLICATION everything FOR ALL TABLES', 'CREATE PUBLICATION')
    sql = ("SELECT * FROM pg_catalog.pg_publication_tables "
           "WHERE pubname IN ('paired','everything') ORDER BY pubname,schemaname,tablename")
    expected = [(pub, schema, "orders", names, None)
                for pub in ("everything", "paired")
                for schema, names in (("east", '{"a b",id}'), ("public", '{id,"NULL","ord,n"}'))]
    ids = client.data_row_values(client.simple_query(server_socket,
        "SELECT oid FROM pg_class WHERE relname='pg_publication_tables'"))
    assert len(ids) == 1, ids
    columns = [(b'pubname', 19, 64), (b'schemaname', 19, 64), (b'tablename', 19, 64),
               (b'attnames', 1003, -1), (b'rowfilter', 25, -1)]
    for extended in (False, True):
        wire = Wire(client, server_socket, extended)
        messages = wire.send_statements(sql)
        rows, state, error, _, tag = runner.decode_wire_result(messages)
        assert (state, tag, rows) == (None, "SELECT 4", list(map(list, expected))), (rows, error)
        assert client.row_description_fields(messages) == [
            (name, int(ids[0][0]), i, oid, size, -1, 0)
            for i, (name, oid, size) in enumerate(columns, 1)]
    query = "SELECT attnames FROM pg_publication_tables WHERE pubname='paired' AND schemaname='public'"
    wire = Wire(client, server_socket, True)
    messages = wire.exchange(wire.parse(query) + wire.bind(result_format=1) +
                             wire.describe_portal() + wire.execute() + wire.packet(b'S'))
    names = (b'id', b'NULL', b'ord,n')
    binary = struct.pack('!iiIii', 1, 0, 19, len(names), 1)
    binary += b''.join(struct.pack('!i', len(n)) + n for n in names)
    assert client.data_row_values(messages) == [[binary]], messages
    assert messages[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')], messages
    write("CREATE TABLE empty_order()", "CREATE TABLE")
    write("CREATE TABLE computed_order(total int GENERATED ALWAYS AS (2) STORED)", "CREATE TABLE")
    write("SELECT tablename,attnames,rowfilter FROM pg_publication_tables WHERE pubname='everything' "
          "AND tablename IN ('empty_order','computed_order') ORDER BY tablename", "SELECT 2",
          [("computed_order", None, None), ("empty_order", None, None)])
    write("CREATE ROLE order_reader", "CREATE ROLE")
    write("SET ROLE order_reader", "SET")
    write("SELECT id FROM public.orders", state="42501")
    write("SELECT tablename,attnames FROM pg_catalog.pg_publication_tables "
          "WHERE pubname='paired' AND schemaname='public'", "SELECT 1",
          [("orders", '{id,"NULL","ord,n"}')])
    write("RESET ROLE", "RESET")
    write("CREATE TABLE listed_tables(label text)", "CREATE TABLE")
    write("INSERT INTO listed_tables SELECT tablename FROM pg_publication_tables "
          "WHERE pubname='paired' AND schemaname='east'", "INSERT 0 1")
    write("SELECT label FROM listed_tables", "SELECT 1", [("orders",)])
    write('ALTER TABLE public.orders DROP COLUMN "ord,n"', "ALTER TABLE")
    write(query, "SELECT 1", [('{id,"NULL"}',)])
    write("ALTER TABLE east.orders RENAME TO receipts", "ALTER TABLE")
    members = "SELECT tablename FROM pg_publication_tables WHERE pubname='paired' ORDER BY tablename"
    write(members, "SELECT 2", [("orders",), ("receipts",)])
    audit_members = "SELECT tablename FROM pg_publication_tables WHERE pubname='east_audit'"
    write(audit_members, "SELECT 1", [("receipts",)])
    write("DROP TABLE east.receipts", "DROP TABLE")
    write("CREATE TABLE east.receipts(id int)", "CREATE TABLE")
    write(members, "SELECT 1", [("orders",)])
    write(audit_members, "SELECT 0")
    write("CREATE TABLE east.pg_publication_tables(proof int)", "CREATE TABLE")
    write("INSERT INTO east.pg_publication_tables VALUES(17)", "INSERT 0 1")
    write("SET search_path TO east,pg_catalog", "SET")
    write("SELECT proof FROM pg_publication_tables", "SELECT 1", [("17",)])
    write("SELECT tablename FROM pg_catalog.pg_publication_tables WHERE pubname='paired'",
          "SELECT 1", [("orders",)])


def check_inherited_member_recovery(client, server):
    query = ("SELECT schemaname,tablename FROM pg_catalog.pg_publication_tables "
             "WHERE pubname='weekly_feed' ORDER BY schemaname,tablename")
    parent = [("public", "weekly_orders")]
    children = [("east", "orders.v2"), ("public", "daily_orders"), ("public", "west_orders")]
    all_tables = sorted(parent + children)
    edit = partial(check_query, client, runner, server["sock"])
    edit("CREATE TABLE weekly_orders(id int)", "CREATE TABLE")
    edit('CREATE TABLE east."orders.v2"() INHERITS(weekly_orders)', "CREATE TABLE")
    edit("CREATE TABLE west_orders() INHERITS(weekly_orders)", "CREATE TABLE")
    edit('CREATE TABLE daily_orders() INHERITS(east."orders.v2",west_orders)', "CREATE TABLE")
    edit("CREATE PUBLICATION weekly_feed FOR TABLE ONLY (public.weekly_orders)", "CREATE PUBLICATION")
    def check_child_lock(check):
        check("SET lock_timeout='150ms'", "SET")
        check("BEGIN", "BEGIN", ready=b"T")
        check("LOCK TABLE ONLY daily_orders IN ROW EXCLUSIVE MODE", "LOCK TABLE", ready=b"T")
        check("LOCK TABLE ONLY daily_orders IN SHARE UPDATE EXCLUSIVE MODE", state="55P03", ready=b"E")
        check("ROLLBACK", "ROLLBACK")

    for decision in ("ROLLBACK", "COMMIT"):
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as peer:
            client.startup(peer, "alice", "info")
            observe = partial(check_query, client, runner, peer)
            edit("BEGIN", "BEGIN", ready=b"T")
            edit("ALTER PUBLICATION weekly_feed SET TABLE ONLY weekly_orders, "
                 "weekly_orders *, ONLY west_orders", "ALTER PUBLICATION", ready=b"T")
            edit(query, "SELECT 4", all_tables, ready=b"T")
            observe(query, "SELECT 1", parent)
            edit("SAVEPOINT keep_all", "SAVEPOINT", ready=b"T")
            edit('ALTER PUBLICATION weekly_feed DROP TABLE east."orders.v2"', "ALTER PUBLICATION",
                 ready=b"T")
            edit(query, "SELECT 2", [*parent, ("public", "west_orders")], ready=b"T")
            edit("ROLLBACK TO keep_all", "ROLLBACK", ready=b"T")
            edit(query, "SELECT 4", all_tables, ready=b"T")
            edit("PREPARE TRANSACTION 'weekly_edit'", "PREPARE TRANSACTION")
            observe(query, "SELECT 1", parent)
            check_child_lock(observe)

        runner.restart_ours_after_crash(server, client)
        edit = partial(check_query, client, runner, server["sock"])
        edit(query, "SELECT 1", parent)
        check_child_lock(edit)
        edit(f"{decision} PREPARED 'weekly_edit'", f"{decision} PREPARED")
        expected = all_tables if decision == "COMMIT" else parent
        edit(query, f"SELECT {len(expected)}", expected)

    edit("CREATE TABLE later_orders() INHERITS(weekly_orders)", "CREATE TABLE")
    edit("ALTER PUBLICATION weekly_feed DROP TABLE weekly_orders", state="42704")
    edit("ALTER PUBLICATION weekly_feed ADD TABLE ONLY west_orders", state="42710")
    edit(query, "SELECT 4", all_tables)
    edit("ALTER PUBLICATION weekly_feed ADD TABLE ONLY later_orders", "ALTER PUBLICATION")
    expected = sorted([*all_tables, ("public", "later_orders")])
    edit(query, "SELECT 5", expected)

    data = Path(server["dir"], "info")
    publication = data / "weekly_feed.publication"
    stored = publication.read_bytes()
    graph = data / ".inherits"
    original = graph.read_bytes()
    for extra in (original.splitlines()[0], b"weekly_orders|missing_orders"):
        try:
            graph.write_bytes(original + b"\n" + extra + b"\n")
            edit("ALTER PUBLICATION weekly_feed SET TABLE weekly_orders", state="XX001")
            assert publication.read_bytes() == stored
        finally:
            graph.write_bytes(original)
        edit(query, "SELECT 5", expected)


def check_prepared_recovery(client, server):
    q = partial(check_query, client, runner, server["sock"])
    q("CREATE TABLE outgoing(id int)", "CREATE TABLE")
    q("CREATE TABLE incoming(id int)", "CREATE TABLE")
    q("CREATE PUBLICATION shipping_watch FOR TABLE outgoing", "CREATE PUBLICATION")
    q("CREATE PUBLICATION receiving_watch FOR TABLE incoming", "CREATE PUBLICATION")
    q("BEGIN", "BEGIN", ready=b"T")
    q("ALTER PUBLICATION shipping_watch SET TABLE incoming", "ALTER PUBLICATION", ready=b"T")
    q("DROP PUBLICATION receiving_watch", "DROP PUBLICATION", ready=b"T")
    q("PREPARE TRANSACTION 'swap_tables'", "PREPARE TRANSACTION")

    data = Path(server["dir"], "info")
    journals = list(data.glob(".publication-txn-*.pubtxn"))
    assert len(journals) == 1, journals
    journal = journals[0]
    original = journal.read_bytes()
    assert original, journal
    with journal.open("r+b") as out:
        out.seek(-1, os.SEEK_END)
        out.write(bytes([original[-1] ^ 1]))
        out.flush()
        os.fsync(out.fileno())
    runner.restart_ours_after_crash(server, client)
    q = partial(check_query, client, runner, server["sock"])
    q("COMMIT PREPARED 'swap_tables'", state="58030")
    assert (data / "shipping_watch.publication").read_text().splitlines()[1:] == ["outgoing"]
    assert (data / "receiving_watch.publication").read_text().splitlines()[1:] == ["incoming"]
    with journal.open("wb") as out:
        out.write(original)
        out.flush()
        os.fsync(out.fileno())
    q("COMMIT PREPARED 'swap_tables'", "COMMIT PREPARED")
    runner.restart_ours_after_crash(server, client)
    q = partial(check_query, client, runner, server["sock"])
    q("SELECT pubname,tablename FROM pg_publication_tables "
      "WHERE pubname IN ('shipping_watch','receiving_watch') ORDER BY pubname,tablename",
      "SELECT 1", [("shipping_watch", "incoming")])
    assert not journal.exists()


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=10) as peer:
            client.startup(peer, "alice", "info")
            check_column_names(client, server["sock"])
            check_query(client, runner, server["sock"], "RESET search_path", "RESET")
            check_membership_transactions(client, runner, server["sock"], peer)
            check_membership_snapshots(client, runner, server["sock"], peer)
        check_inherited_member_recovery(client, server)
        check_prepared_recovery(client, server)
    finally:
        runner.stop_ours(server)
    print("[PUBLICATION TABLES] membership, column names and transaction visibility passed")


if __name__ == "__main__":
    main()
