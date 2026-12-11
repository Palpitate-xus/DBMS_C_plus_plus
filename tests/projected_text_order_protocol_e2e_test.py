#!/usr/bin/env python3
"""Ordinary ORDER BY compares projected text using the bound sorting rules."""
import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def main():
    client = runner.load_protocol_client()
    server = None
    if "--reference18" in sys.argv:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    count = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal count
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}",
                   state=state, ready=ready)
        count += 1

    values = ["hello world", "", None, "NULL", "line1\nline2", "say hi",
              " lead ", "é", "A", "a", "0", "a "]
    # The reference server uses en_US.utf8. C has an independent byte order.
    binary_order = [2, 7, 11, 9, 4, 10, 12, 1, 5, 6, 8, 3]
    fields = [("rendered", 25), ("id", 23)]
    from_table = " FROM projected_order_rows "

    def cells(ids, suffix=""):
        return [(values[i - 1] + suffix if values[i - 1] is not None else None, str(i)) for i in ids]

    try:
        query('CREATE TABLE projected_order_rows(id int PRIMARY KEY,v text,c text COLLATE "C")',
              tag="CREATE TABLE")

        def literal(v):
            return "NULL" if v is None else "'" + v.replace("'", "''") + "'"

        data = ",".join(f"({i},{literal(v)},{literal(v)})" for i, v in enumerate(values, 1))
        query("INSERT INTO projected_order_rows VALUES " + data, tag="INSERT 0 12")

        reverse_locale = [6, 4, 5, 7, 1, 8, 9, 10, 12, 11, 2, 3]
        prefix = "SELECT v || '!' AS rendered,id" + from_table
        order = "DESC NULLS LAST,id"
        query(prefix + "ORDER BY 1 " + order, cells(reverse_locale, "!"), fields)
        query(prefix + "ORDER BY rendered " + order, cells(reverse_locale, "!"), fields)
        query(prefix + "ORDER BY 1 " + order + " LIMIT 5 OFFSET 1", cells(reverse_locale[1:6], "!"), fields)
        query(prefix + "ORDER BY 3 LIMIT 0", state="42P10")

        c_projection = "SELECT (c || '') AS rendered,id" + from_table
        query(c_projection + "ORDER BY rendered,id", cells(binary_order), fields)
        query(c_projection + "ORDER BY 1,id", cells(binary_order), fields)
        query('SELECT (v || \'\') COLLATE "C" AS rendered,id' + from_table + "ORDER BY rendered,id",
              cells(binary_order), fields)
        # A hidden binary sort key is not replaced by the projected alias.
        query("SELECT v || '' AS rendered,id" + from_table + "ORDER BY c NULLS FIRST,rendered DESC,id",
              cells([3] + binary_order[:-1]), fields)
        collision = "SELECT c || '' AS v,id" + from_table
        query(collision + "ORDER BY v,id", cells(binary_order), [("v", 25), ("id", 23)])
        query(collision + "ORDER BY projected_order_rows.v,id",
              cells([2, 11, 10, 12, 9, 8, 1, 7, 5, 4, 6, 3]), [("v", 25), ("id", 23)])
        query('SELECT (v COLLATE "C") || (c COLLATE "POSIX") AS rendered' + from_table +
              'ORDER BY rendered LIMIT 0', state="42P21")
        query("CREATE SEQUENCE projected_order_calls", tag="CREATE SEQUENCE")
        query("SELECT nextval('projected_order_calls')::text || '' AS rendered" + from_table +
              "ORDER BY 1,rendered", [(n,) for n in sorted(map(str, range(1, 13)))], [("rendered", 25)])
        query("SELECT currval('projected_order_calls') AS n", [("12",)], [("n", 20)])

        parameter_sql = c_projection + "WHERE id >= $1 ORDER BY 1,id"
        for mark in (5, 99):
            name = b"projected_order"
            parse = wire.parse(parameter_sql, name=name, oids=(23,)) if mark == 5 else b""
            frames = wire.exchange(parse + wire.bind(name, (str(mark).encode(),)) + wire.describe_portal() +
                                   wire.execute() + wire.packet(b"S"))
            expected = cells([i for i in binary_order if i >= mark])
            wire.check("bound text order", frames, rows=expected, fields=fields, tag=f"SELECT {len(expected)}")
            count += 1

        query('CREATE TABLE projected_order_wide(id int PRIMARY KEY,c text COLLATE "C")', tag="CREATE TABLE")
        for start in range(0, 384, 64):
            rows = ",".join(f"({i},'{i % 7}-'||repeat('x',700))"
                            for j in range(start, start + 64) for i in [(j * 53) % 384])
            query("INSERT INTO projected_order_wide VALUES " + rows, tag="INSERT 0 64")
        wide = "SELECT (c||'') AS k,id FROM projected_order_wide ORDER BY k,id"
        wide_fields = [("k", 25), ("id", 23)]
        expected = [(f"{i % 7}-" + "x" * 700, str(i)) for i in sorted(range(384), key=lambda i: (i % 7, i))]
        for memory in ("16MB", "64kB"):
            query(f"SET work_mem='{memory}'", tag="SET")
            query(wide, expected, wide_fields)
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO projected_order_wide VALUES (384,'')", tag="INSERT 0 1", ready=b"T")
            query(wide, [("", "384")] + expected, wide_fields, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            query(wide, expected, wide_fields)
        print(f"{count} checks passed for projected text ordering.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
