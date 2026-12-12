#!/usr/bin/env python3
"""Verify grouping on a primary key and its dependent columns."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import socket
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


def explain(wire, sql):
    frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
    rows, state, message, _, tag = runner.decode_wire_result(frames)
    assert state is None and tag == "EXPLAIN", (sql, state, message, tag)
    return "\n".join(line[0] for line in rows)


def check_grouping(wire, *, reference):
    wire.command("CREATE TABLE grouped_item(id integer PRIMARY KEY, label text, details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_item VALUES (1,'one',repeat('🧪',5000)), (2,NULL,NULL),"
                 "(3,'three',repeat('汉',6800))", "INSERT 0 3")
    fields = [("id", 23), ("label", 25), ("n", 20)]
    rows = [("1", "one", "1"), ("2", None, "1"), ("3", "three", "1")]
    sql = "SELECT id,label,count(*) AS n FROM grouped_item GROUP BY id,label,details ORDER BY id"
    wire.query(sql, rows=rows, fields=fields, tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY id "
               "HAVING label IS NOT NULL ORDER BY label", rows=[rows[0], rows[2]], fields=fields, tag="SELECT 2")
    wire.query("SELECT i.id,(SELECT i.label || '!') AS label,count(*) AS n FROM grouped_item i "
               "GROUP BY i.id ORDER BY i.id", rows=[("1", "one!", "1"), ("2", None, "1"), ("3", "three!", "1")],
               fields=fields, tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n,grouping(label) AS flag FROM grouped_item "
               "GROUP BY id,label ORDER BY id", rows=[(*row, "0") for row in rows], tag="SELECT 3")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY GROUPING SETS ((id,label),(id)) "
               "ORDER BY id,label", rows=[value for row in rows for value in (row, (row[0], None, row[2]))],
               fields=fields, tag="SELECT 6")
    wire.query("SELECT id,label,count(*) AS n FROM grouped_item GROUP BY ROLLUP(id)", state="42803", tag=None)
    wire.query("SELECT id,label,count(*) AS n FROM (SELECT * FROM grouped_item) derived GROUP BY id",
               state="42803", tag=None)
    if not reference:
        plan = explain(wire, sql)
        assert "redundantGroupKeys=2" in plan and "groupInput=selected columns," in plan, plan

    wire.command("CREATE ROLE grouped_reader", "CREATE ROLE")
    wire.command("GRANT SELECT (id,label) ON grouped_item TO grouped_reader", "GRANT")
    wire.command("SET ROLE grouped_reader", "SET")
    wire.query(sql, state="42501", tag=None)
    wire.query("SELECT id,label,count(*) FROM grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id ORDER BY id",
               rows=rows, tag="SELECT 3")
    wire.command("RESET ROLE", "RESET")

    wire.command("CREATE TABLE grouped_order(id integer,qty integer)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_order VALUES (1,2),(1,5),(4,8),(NULL,7)", "INSERT 0 4")
    wire.query("SELECT i.id,i.label,count(*) AS n FROM grouped_order o LEFT JOIN grouped_item i ON i.id=o.id "
               "GROUP BY i.id,i.label ORDER BY i.id", rows=[("1", "one", "2"), (None, None, "2")],
               fields=fields, tag="SELECT 2")

    wire.command("CREATE TABLE grouped_pair(a integer,b integer,label text,PRIMARY KEY(a,b))", "CREATE TABLE")
    wire.command("INSERT INTO grouped_pair VALUES (1,1,'a'),(1,2,'b')", "INSERT 0 2")
    wire.query("SELECT a,b,label,count(*) FROM grouped_pair GROUP BY a,b,label ORDER BY b",
               rows=[("1", "1", "a", "1"), ("1", "2", "b", "1")], tag="SELECT 2")
    wire.query("SELECT a,label,count(*) FROM grouped_pair GROUP BY a", state="42803", tag=None)

    wire.command("CREATE TABLE grouped_child() INHERITS (grouped_item)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_child VALUES (1,'child','new')", "INSERT 0 1")
    query = "SELECT id,label,count(*) FROM grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id,label ORDER BY id,label"
    wire.query(query, rows=[("1", "child", "1"), *rows], tag="SELECT 4")
    if not reference:
        assert "redundantGroupKeys" not in explain(wire, query)
    wire.query("SELECT id,label,count(*) FROM ONLY grouped_item TABLESAMPLE SYSTEM(100) GROUP BY id,label ORDER BY id",
               rows=rows, tag="SELECT 3")

    wire.command("CREATE TABLE grouped_temp(id integer, label text)", "CREATE TABLE")
    wire.command("CREATE TEMP TABLE grouped_temp(id integer PRIMARY KEY, label text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_temp VALUES (1,'temporary'),(2,NULL)", "INSERT 0 2")
    result = [("1", "temporary", "1"), ("2", None, "1")]
    wire.query("SELECT id,label,count(*) FROM pg_temp.grouped_temp TABLESAMPLE SYSTEM(100) GROUP BY id ORDER BY id",
               rows=result, tag="SELECT 2")
    wire.query("SELECT t.n,t.v,count(*) FROM grouped_temp AS t(n,v) GROUP BY t.n ORDER BY t.n",
               rows=result, tag="SELECT 2")
    wire.query("SELECT id,label,count(*) FROM public.grouped_temp GROUP BY id", state="42803", tag=None)

    wire.command("CREATE TABLE grouped_spill(id integer PRIMARY KEY,label text,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_spill SELECT i,repeat(md5(i::text),8),repeat('x',10000) "
                 "FROM generate_series(1,256) g(i)", "INSERT 0 256")
    wire.command("SET work_mem='64kB'", "SET")
    spill = "SELECT id,left(label,8) AS tag,count(*) FROM grouped_spill GROUP BY id,label,details ORDER BY id DESC LIMIT 2"
    wire.query(spill, rows=[("256", "f718499c", "1"), ("255", "fe131d7f", "1")], tag="SELECT 2")
    if not reference:
        plan = explain(wire, spill)
        assert "redundantGroupKeys=2" in plan and re.search(r"groupSpillBytes=[1-9]\d*", plan), plan
    wire.command("RESET work_mem", "RESET")


def check_recovery(wire, server):
    wire.command("CREATE TABLE grouped_external(id integer PRIMARY KEY,label text,details text)", "CREATE TABLE")
    wire.command("INSERT INTO grouped_external VALUES(1,'left',repeat('🧪',5000)),(2,'right',repeat('汉',6800))",
                 "INSERT 0 2")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE grouped_external SET label='uncommitted' WHERE id=2", "UPDATE 1", b"T")
    runner.restart_ours_after_crash(server, wire.client)
    wire.sock = server["sock"]
    sql = "SELECT id,label,count(*) FROM grouped_external GROUP BY id,label,details ORDER BY id"
    expected = [("1", "left", "1"), ("2", "right", "1")]
    wire.query(sql, rows=expected, tag="SELECT 2")
    toast = Path(server["dir"]) / "info" / "grouped_external.toast.dt"
    hidden = toast.with_suffix(".hidden")
    assert toast.is_file() and toast.stat().st_size > 8192 and not hidden.exists(), toast
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    try:
        runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: toast.rename(hidden))
        wire.sock = server["sock"]
        wire.query(sql, rows=expected, tag="SELECT 2")
        wire.query("SELECT id,octet_length(details),count(*) FROM grouped_external GROUP BY id,details ORDER BY id",
                   state="XX000", tag=None)
        assert not toast.exists(), toast
    finally:
        if hidden.exists():
            runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: hidden.rename(toast))
            wire.sock = server["sock"]
    wire.query("SELECT id,octet_length(details),count(*) FROM grouped_external GROUP BY id,details ORDER BY id",
               rows=[("1", "20000", "1"), ("2", "20400", "1")], tag="SELECT 2")


def main():
    reference = "--reference18" in sys.argv
    extended = "--extended" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
        wire = Wire(client, sock, extended)
        check_grouping(wire, reference=reference)
        if not reference and os.getenv("GROUPED_PRIMARY_KEY_RECOVERY"):
            check_recovery(wire, server)
    print("Grouped primary key and dependent columns passed", "extended" if extended else "simple")


if __name__ == "__main__":
    main()
