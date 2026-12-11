#!/usr/bin/env python3
"""Ordinary view result origins use the view's real catalog identity."""

import os
import socket
import struct
import sys
import uuid

from session_setting_functions_protocol_e2e_test import Wire, runner


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        assert all(os.environ.get(key) for key in ("PGREF_HOST", "PGREF_PORT", "PGREF_PASSWORD"))
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    schema = "view_origin_" + uuid.uuid4().hex[:12]
    base = schema + ".base"
    view = schema + ".report"
    outer = schema + '."Outer.Report"'
    shadow = schema + "_other"
    checks = 0

    def command(sql, tag, ready=b"I"):
        nonlocal checks
        wire.command(sql, tag, ready=ready)
        checks += 1

    def catalog_oid(name, ready=b"I"):
        nonlocal checks
        sql = f"SELECT '{name}'::regclass::oid AS v"
        frames = wire.send_statements(sql)
        values = client.data_row_values(frames)
        assert len(values) == 1 and len(values[0]) == 1 and int(values[0][0]) > 0, (sql, frames)
        wire.check(sql, frames, rows=[(values[0][0].decode(),)], fields=[("v", 26)], ready=ready)
        checks += 1
        return int(values[0][0])

    def int_field(label, owner=0, number=0):
        return (label.encode(), owner, number, 23, 4, -1, 0)

    def results(sql, cols, rows, ready=b"I", modes=("simple", "text", "binary")):
        nonlocal checks
        for mode in modes:
            if mode == "simple":
                frames = wire.send_statements(sql)
                expected_headers = [cols]
                prefix = b"T"
            else:
                name = f"view_origin_{checks}".encode()
                frames = wire.exchange(wire.parse(sql, name) +
                    wire.packet(b"D", b"S" + name + b"\0") + wire.bind(name, result_format=int(mode == "binary")) +
                    wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                expected_headers = [cols, [(*col[:-1], int(mode == "binary")) for col in cols]]
                prefix = b"1tT2T"
            headers = [client.row_description_fields([f]) for f in frames if f[0] == b"T"]
            assert headers == expected_headers, (sql, mode, headers, expected_headers)
            actual = client.data_row_values(frames)
            wanted = [[None if v is None else struct.pack("!i", v) if mode == "binary" and col[3] == 23
                       else str(v).encode() for v, col in zip(row, cols)] for row in rows]
            assert actual == wanted, (sql, mode, actual, wanted)
            assert b"".join(k for k, _ in frames) == prefix + b"D" * len(rows) + b"CZ", (sql, mode, frames)
            assert frames[-2:] == [(b"C", f"SELECT {len(rows)}\0".encode()), (b"Z", ready)], (sql, mode, frames)
            if mode != "simple":
                frames = wire.exchange(wire.packet(b"C", b"S" + name + b"\0") + wire.packet(b"S"))
                assert frames == [(b"3", b""), (b"Z", ready)], frames
            checks += 1

    try:
        command("CREATE SCHEMA " + schema, "CREATE SCHEMA")
        command("CREATE SCHEMA " + shadow, "CREATE SCHEMA")
        command(f"CREATE TABLE {base}(id int, removed int, qty int, label varchar(8))", "CREATE TABLE")
        command(f"INSERT INTO {base} VALUES (1,9,10,'one'),(2,8,20,'two')", "INSERT 0 2")
        command(f"ALTER TABLE {base} DROP COLUMN removed", "ALTER TABLE")
        command(f"CREATE VIEW {view}(item,note,key) AS SELECT qty+2,label,id FROM {base}", "CREATE VIEW")
        command(f"CREATE VIEW {outer} AS SELECT key,item FROM {view}", "CREATE VIEW")
        command(f"CREATE VIEW {shadow}.report AS SELECT id AS item FROM {base} WHERE id=2", "CREATE VIEW")
        base_oid, view_oid, outer_oid, shadow_oid = (catalog_oid(name) for name in (base, view, outer, shadow + ".report"))
        assert len({base_oid, view_oid, outer_oid, shadow_oid}) == 4
        item = int_field("item", view_oid, 1)
        note = (b"note", view_oid, 2, 1043, -1, 12, 0)
        key = int_field("key", view_oid, 3)
        results(f"SELECT item,key FROM {view} ORDER BY key", [item, key], [(12, 1), (22, 2)])
        results(f"SELECT * FROM {view} WHERE false", [item, note, key], [])
        results(f"SELECT note FROM {view} ORDER BY key", [note], [("one",), ("two",)])
        results(f"SELECT r.key AS item,r.item AS key,r.item+1 AS key FROM {view} AS r ORDER BY r.key",
                [int_field("item", view_oid, 3), int_field("key", view_oid, 1), int_field("key")],
                [(1, 12, 13), (2, 22, 23)])
        results(f"SELECT r.p,r.q,r.z FROM {view} r(p,z,q) ORDER BY r.q",
                [int_field("p", view_oid, 1), int_field("q", view_oid, 3), (b"z", *note[1:])],
                [(12, 1, "one"), (22, 2, "two")])
        results(f"SELECT * FROM {outer} ORDER BY key",
                [int_field("key", outer_oid, 1), int_field("item", outer_oid, 2)], [(1, 12), (2, 22)])
        results(f"SELECT q.* FROM (SELECT key,item FROM {view}) q ORDER BY q.key", [key, item], [(1, 12), (2, 22)])
        results(f"WITH q(x,y) AS (SELECT item,key FROM {view}) SELECT x,y FROM q ORDER BY y",
                [int_field("x", view_oid, 1), int_field("y", view_oid, 3)], [(12, 1), (22, 2)])
        results(f"SELECT b.qty,r.item,b.id FROM {base} b JOIN {view} r ON b.id=r.key ORDER BY b.id",
                [int_field("qty", base_oid, 3), item, int_field("id", base_oid, 1)], [(10, 12, 1), (20, 22, 2)])
        results(f"SELECT a.item,b.key FROM {view} a JOIN {view} b ON a.key=b.key ORDER BY b.key",
                [item, key], [(12, 1), (22, 2)])
        command(f"SET search_path TO {shadow},{schema},pg_catalog", "SET")
        # Use a subquery so both the search path and bound occurrence matter.
        results("SELECT r.item FROM (SELECT item FROM report) r WHERE r.item=2 ORDER BY 1",
                [int_field("item", shadow_oid, 1)], [(2,)])
        command("SET search_path TO public,pg_catalog", "SET")
        command("BEGIN", "BEGIN", ready=b"T")
        command("SAVEPOINT before_rename", "SAVEPOINT", ready=b"T")
        command(f"ALTER VIEW {view} RENAME COLUMN item TO staged", "ALTER VIEW", ready=b"T")
        results(f"SELECT staged FROM {view} ORDER BY key", [int_field("staged", view_oid, 1)], [(12,), (22,)],
                ready=b"T", modes=("simple",))
        command("ROLLBACK TO before_rename", "ROLLBACK", ready=b"T")
        results(f"SELECT item FROM {view} ORDER BY key", [item], [(12,), (22,)], ready=b"T", modes=("simple",))
        command("COMMIT", "COMMIT")
        command("BEGIN", "BEGIN", ready=b"T")
        command(f"ALTER VIEW {view} RENAME COLUMN item TO uncommitted", "ALTER VIEW", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        assert catalog_oid(view) == view_oid
        assert catalog_oid(outer) == outer_oid
        results(f"SELECT item,key FROM {view} ORDER BY key", [item, key], [(12, 1), (22, 2)])
        results(f"SELECT item FROM {outer} ORDER BY key", [int_field("item", outer_oid, 2)], [(12,), (22,)])
        command(f"DROP VIEW {outer}", "DROP VIEW")
        command(f"DROP VIEW {view}", "DROP VIEW")
        command(f"CREATE VIEW {view} AS SELECT qty AS item,id AS key FROM {base}", "CREATE VIEW")
        replaced = catalog_oid(view)
        assert replaced != view_oid
        results(f"SELECT item,key FROM {view} ORDER BY key", [int_field("item", replaced, 1), int_field("key", replaced, 2)],
                [(10, 1), (20, 2)])
        print(f"{checks} ordinary view origin checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
