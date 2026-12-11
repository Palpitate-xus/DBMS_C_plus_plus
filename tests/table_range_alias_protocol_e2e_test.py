#!/usr/bin/env python3
"""Ordinary table column alias lists bind actual cells and describe their origins."""

import os
import socket
import struct
import sys
import uuid

from numeric_trim_scale_protocol_e2e_test import binary_numeric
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
    schema = "range_alias_" + uuid.uuid4().hex[:12]
    table, wide = schema + ".items", schema + ".wide"
    checks = 0

    def command(sql, tag, ready=b"I"):
        nonlocal checks
        wire.command(sql, tag, ready=ready)
        checks += 1

    def relation_id(name):
        nonlocal checks
        sql = f"SELECT '{name}'::regclass::oid AS v"
        frames = wire.send_statements(sql)
        data = client.data_row_values(frames)
        assert len(data) == 1 and len(data[0]) == 1 and int(data[0][0]) > 0, (sql, frames)
        wire.check(sql, frames, rows=[(data[0][0].decode(),)], fields=[("v", 26)])
        checks += 1
        return int(data[0][0])

    def result(sql, cols, rows, modes=("simple", "text", "binary"), inputs=(), ready=b"I"):
        nonlocal checks
        for mode in modes:
            binary = mode == "binary"
            if mode == "simple":
                assert not inputs
                frames = wire.send_statements(sql)
                expected_headers = [cols]
                prefix = b"T"
            else:
                name = f"alias_{checks}".encode()
                parse = wire.parse(sql, name, tuple(item[0] for item in inputs))
                args = tuple(struct.pack("!i", value) if binary else str(value).encode()
                             for _, _, value in inputs)
                frames = wire.exchange(parse + wire.packet(b"D", b"S" + name + b"\0") +
                    wire.bind(name, args, result_format=int(binary), input_formats=(int(binary),) if args else ()) +
                    wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                assert frames[:2] == [(b"1", b""), (b"t", struct.pack("!H" + "I" * len(inputs),
                    len(inputs), *(item[1] for item in inputs)))], (sql, mode, frames)
                expected_headers = [cols, [(*col[:-1], int(binary)) for col in cols]]
                prefix = b"1tT2T"
            actual = [client.row_description_fields([f]) for f in frames if f[0] == b"T"]
            assert actual == expected_headers, (sql, mode, actual, expected_headers, frames)
            want = [[None if value is None else struct.pack("!i", int(value)) if binary and col[3] == 23
                     else struct.pack("!q", int(value)) if binary and col[3] == 20
                     else binary_numeric(str(value)) if binary and col[3] == 1700
                     else str(value).encode() for value, col in zip(row, cols)] for row in rows]
            assert client.data_row_values(frames) == want, (sql, mode, frames, want)
            assert b"".join(k for k, _ in frames) == prefix + b"D" * len(rows) + b"CZ", (sql, mode, frames)
            assert frames[-2:] == [(b"C", f"SELECT {len(rows)}\0".encode()), (b"Z", ready)], (sql, mode, frames)
            if mode != "simple":
                closed = wire.exchange(wire.packet(b"C", b"S" + name + b"\0") + wire.packet(b"S"))
                assert closed == [(b"3", b""), (b"Z", ready)], closed
            checks += 1

    def rejected(sql, state, ready=b"I", parse=True):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, tag=None, state=state, ready=ready)
        assert b"".join(k for k, _ in frames) == b"EZ", (sql, frames)
        checks += 1
        if parse:
            frames = wire.exchange(wire.parse(sql, b"rejected_alias") + wire.packet(b"S"))
            wire.check(sql, frames, tag=None, state=state, ready=ready)
            assert b"".join(k for k, _ in frames) == b"EZ", (sql, frames)
            checks += 1

    def field(name, owner, num, oid=23, size=4, modifier=-1):
        return (name.encode(), owner, num, oid, size, modifier, 0)

    try:
        command("CREATE SCHEMA " + schema, "CREATE SCHEMA")
        command(f'CREATE TABLE {table}(id int,removed int,s varchar(5),x int,"S" numeric(8,2))', "CREATE TABLE")
        command(f"INSERT INTO {table} VALUES (1,9,'mine',5,1.15),(2,8,NULL,6,2.05)", "INSERT 0 2")
        command(f"ALTER TABLE {table} DROP COLUMN removed", "ALTER TABLE")
        oid = relation_id(table)
        key = field("k", oid, 1)
        note = field("note", oid, 3, 1043, -1, 9)
        x = field("x", oid, 4)
        numeric = field("S", oid, 5, 1700, -1, (8 << 16) + 2 + 4)
        result(f"SELECT z.* FROM {table} AS z(k,note) ORDER BY k", [key, note, x, numeric],
               [(1, "mine", 5, "1.15"), (2, None, 6, "2.05")])
        result(f"SELECT * FROM {table} AS z(k,note) WHERE false", [key, note, x, numeric], [])
        result(f'SELECT z."K", z.s, z."S" FROM {table} z("K") ORDER BY z."K" DESC',
               [field("K", oid, 1), field("s", oid, 3, 1043, -1, 9), numeric],
               [(2, None, "2.05"), (1, "mine", "1.15")])
        result(f"SELECT note AS k,k AS note,note||note AS computed FROM {table} AS z(k,note) WHERE k=1",
               [field("k", oid, 3, 1043, -1, 9), field("note", oid, 1), field("computed", 0, 0, 25, -1)],
               [("mine", 1, "minemine")])
        # The alias "x" belongs to the first column; it does not become the
        # physical column also spelled x when that column has another alias.
        result(f'SELECT z.x,z.actual,z."S" FROM {table} z(x,note,actual) ORDER BY z.x',
               [field("x", oid, 1), field("actual", oid, 4), numeric],
               [(1, 5, "1.15"), (2, 6, "2.05")])
        result(f"SELECT * FROM {table} z(dup,dup) ORDER BY x",
               [field("dup", oid, 1), field("dup", oid, 3, 1043, -1, 9), x, numeric],
               [(1, "mine", 5, "1.15"), (2, None, 6, "2.05")])
        result(f"SELECT k,note FROM {table} z(k,note) WHERE k=$1", [key, note], [(1, "mine")],
               modes=("text", "binary"), inputs=((0, 23, 1),))
        result(f"SELECT SUM(k) AS total FROM {table} z(k)", [field("total", 0, 0, 20, 8)], [(3,)])
        for sql, state in (
            (f"SELECT z.dup FROM {table} z(dup,dup) WHERE false", "42702"),
            (f"SELECT * FROM {table} z(a,b,c,d,e) LIMIT 0", "42P10"),
            (f"SELECT id FROM {table} z(k) WHERE false", "42703"),
            (f"SELECT items.k FROM {table} z(k) LIMIT 0", "42P01"),
        ):
            rejected(sql, state)

        names = [f"c{i:02d}" for i in range(24)]
        command(f"CREATE TABLE {wide}(" + ",".join(name + " int" for name in names) + ")", "CREATE TABLE")
        command(f"ALTER TABLE {wide} DROP COLUMN c07", "ALTER TABLE")
        wide_oid = relation_id(wide)
        # Exercise the wide-descriptor index independently of the alias-list
        # route, reorder columns, and project the same physical cell twice.
        chosen = [23, 4, 12, 4, 0, 18, 5, 15]
        select = ",".join(f'a.c{i:02d} AS r{position}' for position, i in enumerate(chosen))
        result(f"SELECT {select} FROM {wide} a WHERE false",
               [field(f"r{position}", wide_oid, i + 1) for position, i in enumerate(chosen)], [])
        result(f"SELECT * FROM {wide} WHERE false",
               [field(name, wide_oid, i + 1) for i, name in enumerate(names) if i != 7], [])

        command("BEGIN", "BEGIN", ready=b"T")
        command("SAVEPOINT before_bad_alias", "SAVEPOINT", ready=b"T")
        command(f"INSERT INTO {table}(id,s,x) VALUES (3,'temp',7)", "INSERT 0 1", ready=b"T")
        rejected(f"SELECT id FROM {table} z(k)", "42703", ready=b"E", parse=False)
        command("ROLLBACK TO before_bad_alias", "ROLLBACK", ready=b"T")
        result(f"SELECT k FROM {table} z(k) ORDER BY k", [key], [(1,), (2,)], modes=("simple",), ready=b"T")
        command(f"ALTER TABLE {table} RENAME COLUMN id TO aborted_name", "ALTER TABLE", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        assert relation_id(table) == oid
        result(f"SELECT id,x FROM {table} ORDER BY id", [field("id", oid, 1), x], [(1, 5), (2, 6)])
        result(f"SELECT k,note FROM {table} z(k,note) ORDER BY k", [key, note], [(1, "mine"), (2, None)])
        print(f"{checks} table column-alias checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
