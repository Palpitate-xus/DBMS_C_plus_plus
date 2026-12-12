#!/usr/bin/env python3
"""Check integer index candidates, rechecks and pagination on ordinary reads."""

from contextlib import ExitStack
from pathlib import Path
import socket
import struct
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


FIELDS = [("batch", 23), ("qty", 23)]
BASE = "SELECT batch,qty FROM batch_rows WHERE "
CHOSEN = BASE + "batch IN (3,10,3,NULL) AND qty>2 ORDER BY qty DESC,batch LIMIT 4 OFFSET 1"
FIRST = [("10", "8"), ("3", "7"), ("10", "7"), ("3", "6")]
MOVED = [("3", "7"), ("10", "7"), ("3", "6"), ("10", "6")]


def explain(wire, sql):
    frames = wire.send_statements("EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF) " + sql)
    rows, state, error, _, tag = runner.decode_wire_result(frames)
    assert state is None and tag == "EXPLAIN", (sql, state, error, tag)
    return "\n".join(row[0] for row in rows)


def indexed(wire, sql, rows, keys):
    plan = explain(wire, sql)
    assert "usedSecondaryKeys=true" in plan and "keyColumn=batch," in plan, (sql, plan)
    assert f"heapRowsFetched={rows}," in plan and f"lookupKeys={keys}," in plan, (sql, plan)
    assert "Materialize" not in plan, plan


def counts(wire):
    rows, state, _, _, _ = runner.decode_wire_result(wire.send_statements("SELECT * FROM pg_catalog.pg_stat_tables"))
    assert state is None
    entry = next(row for row in rows if row[0] == "batch_rows")
    return [int(value) for value in entry[1:5]]


def check(wire, peer, reference):
    wire.command("CREATE TABLE batch_rows(batch integer,qty integer,pad text,note text)", "CREATE TABLE")
    wire.command("INSERT INTO batch_rows SELECT (i-1)/8-12,1+(i-1)%8,repeat(md5(i::text),32),"
                 "repeat(md5((i+1)::text),625) FROM generate_series(1,256) g(i) ORDER BY i", "INSERT 0 256")
    wire.command("INSERT INTO batch_rows VALUES(NULL,7,NULL,NULL),(NULL,8,NULL,NULL)", "INSERT 0 2")
    wire.command("CREATE INDEX batch_rows_key ON batch_rows(batch)", "CREATE INDEX")
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")

    def rows(sql, expected, fetched, keys, fields=FIELDS):
        if not reference:
            before = counts(wire)
        wire.query(sql, rows=expected, fields=fields, tag=f"SELECT {len(expected)}")
        if not reference:
            delta = [b-a for a, b in zip(before, counts(wire))]
            assert delta == [0, 0, 1, fetched], (sql, delta, fetched)
            indexed(wire, sql, fetched, keys)

    rows(CHOSEN, FIRST, 16, 2)
    rows(BASE + "batch IN (700,701) ORDER BY qty LIMIT 2", [], 0, 2)
    rows(BASE + "batch BETWEEN -11 AND -9 ORDER BY batch DESC,qty LIMIT 3",
         [("-9", str(q)) for q in (1, 2, 3)], 24, 3)
    rows(BASE + "2<batch AND batch<=4 AND qty=3 ORDER BY batch", [("3", "3"), ("4", "3")], 16, 2)
    rows(BASE + "batch=-9 OR batch=10 ORDER BY qty DESC,batch LIMIT 2", [("-9", "8"), ("10", "8")], 16, 2)
    rows(BASE + "(batch IN (3,10) AND qty=1) OR (batch=10 AND qty>=7) ORDER BY batch,qty",
         [("3", "1"), ("10", "1"), ("10", "7"), ("10", "8")], 16, 2)
    rows("SELECT DISTINCT qty FROM batch_rows WHERE batch IN (3,10) ORDER BY qty DESC LIMIT 2",
         [("8",), ("7",)], 16, 2, [("qty", 23)])
    rows("SELECT b.qty AS units FROM batch_rows b WHERE b.batch IN (3,10) ORDER BY b.batch,b.qty LIMIT 2",
         [("1",), ("2",)], 16, 2, [("units", 23)])
    rows("SELECT qty,octet_length(note) AS n FROM batch_rows WHERE batch=10 ORDER BY qty DESC LIMIT 1",
         [("8", "20000")], 8, 1, [("qty", 23), ("n", 23)])

    # SQL leaves peer order unspecified, including the last tied page.
    for sql, expected in (
        (BASE + "batch IN (10,3,10)", [[str(k), str(q)] for k in (10, 3) for q in range(1, 9)]),
        (BASE + "batch IN (3,10) ORDER BY qty DESC FETCH FIRST 1 ROW WITH TIES", [["10", "8"], ["3", "8"]]),
    ):
        if not reference:
            before = counts(wire)
        frames = wire.send_statements(sql)
        actual, state, _, names, tag, types = runner.decode_wire_result(frames, include_types=True)
        assert state is None and tag == f"SELECT {len(expected)}" and frames[-1] == (b"Z", b"I"), frames
        assert sorted(actual) == expected and list(zip(names, types)) == FIELDS, frames
        if not reference:
            assert [b-a for a, b in zip(before, counts(wire))] == [0, 0, 1, 16], sql
            indexed(wire, sql, 16, 2)

    nulls = BASE + "batch IS NULL OR batch=3 ORDER BY batch NULLS FIRST,qty LIMIT 3"
    wire.query(nulls, rows=[(None, "7"), (None, "8"), ("3", "1")], fields=FIELDS, tag="SELECT 3")
    other = BASE + "batch=10 OR qty=8 ORDER BY batch,qty LIMIT 2"
    wire.query(other, rows=[("-12", "8"), ("-11", "8")], fields=FIELDS, tag="SELECT 2")
    wide = BASE + "batch BETWEEN -12 AND 19 ORDER BY batch,qty LIMIT 1"
    wire.query(wide, rows=[("-12", "1")], fields=FIELDS, tag="SELECT 1")
    wire.query(BASE + "batch IN (3,10) AND qty/0>1 ORDER BY batch", state="22012", tag=None)
    wire.query(BASE + "batch IN (3,10) ORDER BY missing_column", state="42703", tag=None)
    if not reference:
        for sql in (nulls, other):
            assert "IntegerSecondaryIndexKeys" not in explain(wire, sql)
        assert "usedSecondaryKeys=false" in explain(wire, wide)
        wire.command("SET work_mem='64kB'", "SET")
        text = "SELECT octet_length(note) AS n FROM batch_rows WHERE batch IN (3,10) ORDER BY qty LIMIT 1"
        wire.query(text, rows=[("20000",)], fields=[("n", 23)], tag="SELECT 1")
        assert "usedSecondaryKeys=false" in explain(wire, text)
        wire.command("RESET work_mem", "RESET")
        wire.command("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
        wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
        assert "usedSecondaryKeys=false" in explain(wire, CHOSEN)
        wire.command("ROLLBACK", "ROLLBACK")

    if wire.extended:
        sql = BASE + "batch IN ($1,$2) ORDER BY batch,qty LIMIT 2"
        name = b"list_read"
        wire.check(sql, wire.exchange(wire.parse(sql, name, (23,23)) + wire.packet(b"S")), tag=None)
        for args, wanted in (((3,10), 3), ((-11,-11), -11), ((None,10), 10), ((None,None), None)):
            values = tuple(None if v is None else struct.pack("!i", v) for v in args)
            frames = wire.exchange(wire.bind(name, values, input_formats=(1,), result_format=1) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            expected = [] if wanted is None else [[struct.pack("!i", wanted), struct.pack("!i", q)] for q in (1,2)]
            assert wire.client.data_row_values(frames) == expected, frames
            assert [(f[0].decode(), f[3], f[6]) for f in wire.client.row_description_fields(frames)] == [
                ("batch", 23, 1), ("qty", 23, 1)]
            assert frames[-2:] == [(b"C", f"SELECT {len(expected)}\0".encode()), (b"Z", b"I")], frames

    # Reuse exactly the same query across DDL. A partial index on the
    # same column leaves out rows required by this page.
    wire.command("DROP INDEX batch_rows_key", "DROP INDEX")
    wire.command("CREATE INDEX batch_rows_some ON batch_rows(batch) WHERE qty<7", "CREATE INDEX")
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4")
    if not reference:
        assert "IntegerSecondaryIndexKeys" not in explain(wire, CHOSEN)
    wire.command("DROP INDEX batch_rows_some", "DROP INDEX")
    wire.command("CREATE INDEX batch_rows_key ON batch_rows(batch)", "CREATE INDEX")
    rows(CHOSEN, FIRST, 16, 2)

    update = "UPDATE batch_rows SET batch=99 WHERE batch=10 AND qty=8"
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command(update, "UPDATE 1", b"T")
    wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
    peer.command(update, "UPDATE 1")
    wire.query(CHOSEN, rows=FIRST, fields=FIELDS, tag="SELECT 4", ready=b"T")
    if not reference:
        assert "usedSecondaryKeys=false" in explain(wire, CHOSEN)
    wire.command("COMMIT", "COMMIT")
    rows(CHOSEN, MOVED, 15, 2)


def recovery(wire, server):
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE batch_rows SET batch=99 WHERE batch=3 AND qty=7", "UPDATE 1", b"T")
    runner.restart_ours_after_crash(server, wire.client)
    wire.sock = server["sock"]
    wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4")
    indexed(wire, CHOSEN, 15, 2)
    wire.check("CHECKPOINT", wire.client.simple_query(wire.sock, "CHECKPOINT"), tag="CHECKPOINT")
    toast = Path(server["dir"]) / "info" / "batch_rows.toast.dt"
    hidden = toast.with_suffix(".hidden")
    assert toast.is_file() and toast.stat().st_size > 8192 and not hidden.exists()
    try:
        runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: toast.rename(hidden))
        wire.sock = server["sock"]
        wire.query(CHOSEN, rows=MOVED, fields=FIELDS, tag="SELECT 4")
        indexed(wire, CHOSEN, 15, 2)
        assert not toast.exists()
    finally:
        if hidden.exists():
            runner.restart_ours_after_crash(server, wire.client, before_restart=lambda: hidden.rename(toast))
            wire.sock = server["sock"]
    wire.query("SELECT octet_length(note) AS n FROM batch_rows WHERE batch IN (3,10) LIMIT 1",
               rows=[("20000",)], fields=[("n", 23)])


def main():
    reference = "--reference18" in sys.argv
    extended = "--extended" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, db, password=password)
            runner.verify_reference_version(client, sock)
            peer = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(peer, user, db, password=password)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer, "alice", "info")
        wire = Wire(client, sock, extended)
        check(wire, Wire(client, peer, extended), reference)
        if not reference:
            recovery(wire, server)
    print("Secondary integer reads passed", "extended" if extended else "simple")


if __name__ == "__main__":
    main()
