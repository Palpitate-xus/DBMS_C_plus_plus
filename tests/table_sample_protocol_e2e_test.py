#!/usr/bin/env python3
"""Exercise physical table sampling through both PostgreSQL query protocols."""

from contextlib import ExitStack
import os
import re
import socket
from struct import pack
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


def sample(method, percent, seed="17.25"):
    return f"sample_data TABLESAMPLE {method}({percent}) REPEATABLE({seed})"


def run_rows(wire, sql):
    frames = wire.send_statements(sql)
    rows, state, message, _, tag = runner.decode_wire_result(frames)
    expected = "EXPLAIN" if sql.startswith("EXPLAIN ") else f"SELECT {len(rows)}"
    assert state is None and tag == expected, (sql, state, message, tag, frames[-1])
    return rows


def check_parameters(wire):
    statement = b"table_sample_params"
    sql = "SELECT count(*) AS n FROM " + sample("SYSTEM", "$1", "$2")
    frames = wire.exchange(wire.parse(sql, statement) +
                           wire.packet(b"D", b"S" + statement + b"\0") + wire.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"t", b"T", b"Z"], frames
    assert frames[1][1] == pack("!HII", 2, 700, 701), frames
    for parameters, expected in (((pack("!f", 100), pack("!d", -9.5)), 512),
                                 ((pack("!f", 0), pack("!d", 10.0)), 0)):
        frames = wire.exchange(wire.bind(statement, parameters, result_format=1, input_formats=(1,)) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(frames) == [[pack("!q", expected)]], frames
        assert wire.client.row_description_fields(frames)[0][3:] == (20, 8, -1, 1), frames
        assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], frames
    negative = wire.exchange(wire.bind(statement, (b"-1", b"0")) + wire.execute() + wire.packet(b"S"))
    wire.check("sample parameter range", negative, state="2202H", tag=None)
    missing_seed = wire.exchange(wire.bind(statement, (b"100", None)) + wire.execute() + wire.packet(b"S"))
    wire.check("null sample seed", missing_seed, state="2202G", tag=None)
    wire.command("PREPARE sample_sql AS " + sql, "PREPARE")
    wire.query("EXECUTE sample_sql(100, 22)", rows=[("512",)], fields=[("n", 20)])
    wire.query("EXECUTE sample_sql(0, 22)", rows=[("0",)], fields=[("n", 20)])


def check_sample(wire, *, reference):
    wire.command("CREATE TABLE sample_data(id integer PRIMARY KEY, note text)", "CREATE TABLE")
    wire.command("INSERT INTO sample_data SELECT i, CASE WHEN i % 5 = 0 THEN NULL "
                 "ELSE repeat(md5(i::text), 15) END FROM generate_series(1,512) g(i)", "INSERT 0 512")
    stable = {}
    for method in ("SYSTEM", "BERNOULLI"):
        count = f"SELECT count(*) AS n FROM {sample(method, 0)}"
        wire.query(count, rows=[("0",)], fields=[("n", 20)])
        count = f"SELECT count(*) AS n, count(note) AS notes FROM {sample(method, 100)}"
        wire.query(count, rows=[("512", "410")], fields=[("n", 20), ("notes", 20)])
        table = sample(method, 40)
        query = f"SELECT id FROM {table} ORDER BY id"
        stable[query] = subset = run_rows(wire, query)
        assert 0 < len(subset) < 512, (table, len(subset))
        assert subset == run_rows(wire, query), method
        assert len({row[0] for row in subset}) == len(subset), method
        assert run_rows(wire, f"SELECT id FROM {table} WHERE id % 2 = 0 ORDER BY id") == [
            row for row in subset if int(row[0]) % 2 == 0]
        assert run_rows(wire, f"SELECT id FROM {sample(method, 40, '-0.0')} ORDER BY id") == run_rows(
            wire, f"SELECT id FROM {sample(method, 40, '0.0')} ORDER BY id")

    wire.query("SELECT a.x FROM sample_data AS a(x) TABLESAMPLE pg_catalog.system(100.0000001) "
               "REPEATABLE('Infinity') WHERE a.x=11", rows=[("11",)], fields=[("x", 23)])
    wire.query("SELECT note FROM " + sample("BERNOULLI", 100) + " WHERE id=5",
               rows=[(None,)], fields=[("note", 25)])
    wire.query("SELECT count(*) AS n FROM sample_data TABLESAMPLE system((SELECT 100))",
               rows=[("512",)], fields=[("n", 20)])
    wire.query("SELECT count(*) FROM sample_data TABLESAMPLE system(100::float8)", rows=[("512",)])
    wire.query("SELECT a.i FROM sample_data TABLESAMPLE system(0) AS a(i)", state="42601", tag=None)
    wire.query("SELECT * FROM (SELECT 1) AS a TABLESAMPLE system(1)", state="42601", tag=None)
    wire.query("TABLE sample_data TABLESAMPLE system(1)", state="42601", tag=None)
    for clause, state in (
        ("system()", "42601"), ("system(100,0)", "2202H"), ("system(-1)", "2202H"),
        ("system(101)", "2202H"), ("bernoulli(NULL)", "2202H"), ("bernoulli('NaN')", "2202H"),
        ("system(1) REPEATABLE(NULL)", "2202G"), ("system(-1) REPEATABLE(NULL)", "2202G"),
        ("system('10'::text)", "42804"),
        ("system(id)", "42703"), ("system(sum(100))", "42803"),
        ('"SYSTEM"(10)', "42704"), ("unknown_sampler(10)", "42704"),
    ):
        wire.query(f"SELECT id FROM sample_data TABLESAMPLE {clause}", state=state, tag=None)

    wire.query("WITH w AS (SELECT id FROM " + sample("SYSTEM", 100) + ") "
               "SELECT count(*) AS n FROM w WHERE id <= 9", rows=[("9",)], fields=[("n", 20)])
    wire.query("WITH w AS (SELECT id FROM sample_data) SELECT * FROM w TABLESAMPLE system(100)",
               state="0A000", tag=None)
    wire.query("SELECT a.id FROM sample_data AS a TABLESAMPLE system(100) "
               "JOIN sample_data AS b TABLESAMPLE bernoulli(100) ON a.id=b.id WHERE a.id=1", rows=[("1",)])
    wire.query("SELECT count(*) AS n FROM " + sample("BERNOULLI", 100) + " WHERE id<6 GROUP BY id % 2 ORDER BY n",
               rows=[("2",), ("3",)], tag="SELECT 2")
    wire.query("SELECT id FROM " + sample("SYSTEM", 0) + " UNION ALL SELECT id FROM " +
               sample("BERNOULLI", 100) + " WHERE id=4", rows=[("4",)])
    wire.query("SELECT count(*) FROM " + sample("SYSTEM", -1) + " WHERE false", rows=[("0",)])
    wire.query("SELECT id FROM " + sample("SYSTEM", -1) + " LIMIT 0", tag="SELECT 0")
    assert any("Sample Scan" in line[0] for line in run_rows(
        wire, "EXPLAIN (COSTS OFF) SELECT id FROM " + sample("SYSTEM", -1)))
    if not reference:
        def pages(method, percent):
            rows = run_rows(wire, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT count(*) FROM " +
                            sample(method, percent))
            match = re.search(r"samplePagesRead[\s=:]+(\d+)", "\n".join(row[0] for row in rows))
            assert match, rows
            return int(match.group(1))

        full = pages("SYSTEM", 100)
        assert 0 < pages("SYSTEM", 40) < full
        assert pages("BERNOULLI", 40) == full
        assert pages("SYSTEM", 0) == pages("BERNOULLI", 0) == 0
    check_parameters(wire)
    return stable


def check_sources(wire, *, reference):
    wire.command("CREATE TABLE sample_parent(id integer)", "CREATE TABLE")
    wire.command("CREATE TABLE sample_child(extra text) INHERITS (sample_parent)", "CREATE TABLE")
    wire.command("INSERT INTO sample_parent VALUES (1)", "INSERT 0 1")
    wire.command("INSERT INTO sample_child(id,extra) VALUES (2,'child')", "INSERT 0 1")
    wire.query("SELECT id FROM sample_parent TABLESAMPLE system(100) ORDER BY id",
               rows=[("1",), ("2",)], tag="SELECT 2")
    wire.query("SELECT id FROM ONLY sample_parent TABLESAMPLE bernoulli(100)", rows=[("1",)])

    wire.command("CREATE TABLE sample_partitioned(id integer) PARTITION BY RANGE (id)", "CREATE TABLE")
    if reference:
        wire.command("CREATE TABLE sample_low PARTITION OF sample_partitioned FOR VALUES FROM (0) TO (10)",
                     "CREATE TABLE")
        wire.command("CREATE TABLE sample_high PARTITION OF sample_partitioned FOR VALUES FROM (10) TO (20)",
                     "CREATE TABLE")
        wire.command("INSERT INTO sample_partitioned VALUES (1),(11)", "INSERT 0 2")
        wire.query("SELECT id FROM sample_partitioned TABLESAMPLE bernoulli(100) ORDER BY id",
                   rows=[("1",), ("11",)], tag="SELECT 2")
    else:
        wire.query("SELECT id FROM sample_partitioned TABLESAMPLE bernoulli(100)", tag="SELECT 0")
    wire.query("SELECT id FROM sample_partitioned TABLESAMPLE system(0)", tag="SELECT 0")
    wire.query("SELECT id FROM ONLY sample_partitioned TABLESAMPLE system(100)", tag="SELECT 0")
    wire.query("SELECT id FROM ONLY sample_partitioned TABLESAMPLE system(-1)", tag="SELECT 0")

    wire.command("CREATE MATERIALIZED VIEW sample_mat AS SELECT id FROM sample_parent", "SELECT 2")
    wire.query("SELECT count(*) FROM sample_mat TABLESAMPLE system(100)", rows=[("2",)])
    wire.command("CREATE VIEW sample_view AS SELECT id FROM sample_parent", "CREATE VIEW")
    wire.query("SELECT id FROM sample_view TABLESAMPLE system(100)", state="0A000", tag=None)
    wire.query("SELECT (SELECT count(*) FROM ONLY sample_parent TABLESAMPLE system(a.i)) AS n "
               "FROM (VALUES (0),(100)) AS a(i) ORDER BY i", rows=[("0",), ("1",)], tag="SELECT 2")

    wire.command("CREATE TABLE sample_insert(id integer)", "CREATE TABLE")
    wire.command("INSERT INTO sample_insert SELECT id FROM sample_parent TABLESAMPLE system(0)", "INSERT 0 0")
    wire.command("INSERT INTO sample_insert SELECT id FROM sample_parent TABLESAMPLE system(100)", "INSERT 0 2")
    wire.query("SELECT id FROM sample_insert ORDER BY id", rows=[("1",), ("2",)], tag="SELECT 2")

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("INSERT INTO sample_data VALUES (1000,'in progress')", "INSERT 0 1", b"T")
    wire.command("DELETE FROM sample_data WHERE id=1", "DELETE 1", b"T")
    wire.query("SELECT id FROM " + sample("BERNOULLI", 100) + " WHERE id IN (1,1000)",
               rows=[("1000",)], ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query("SELECT id FROM " + sample("SYSTEM", 100) + " WHERE id IN (1,1000)", rows=[("1",)])

    wire.command("CREATE ROLE sample_reader", "CREATE ROLE")
    wire.command("ALTER TABLE sample_data ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command("CREATE POLICY sample_visibility ON sample_data FOR SELECT USING (id % 2=0)", "CREATE POLICY")
    wire.command("SET ROLE sample_reader", "SET")
    wire.query("SELECT count(*) FROM " + sample("SYSTEM", 0), state="42501", tag=None)
    wire.command("RESET ROLE", "RESET")
    wire.command("GRANT SELECT (id) ON sample_data TO sample_reader", "GRANT")
    wire.command("SET ROLE sample_reader", "SET")
    wire.query("SELECT count(id) FROM " + sample("BERNOULLI", 100), rows=[("256",)])
    wire.query("SELECT note FROM " + sample("SYSTEM", 0), state="42501", tag=None)
    wire.command("RESET ROLE", "RESET")


def check_snapshot(wire, peer):
    sql = "SELECT count(*) FROM " + sample("SYSTEM", 100)
    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(sql, rows=[("512",)], ready=b"T")
    peer.command("INSERT INTO sample_data VALUES (1001,'committed by peer')", "INSERT 0 1")
    wire.query(sql, rows=[("512",)], ready=b"T")
    wire.command("COMMIT", "COMMIT")
    wire.query(sql, rows=[("513",)])
    peer.command("DELETE FROM sample_data WHERE id=1001", "DELETE 1")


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
            peer = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(peer, user, database, password=password)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer, "alice", "info")
        wire = Wire(client, sock, extended)
        stable = check_sample(wire, reference=reference)
        check_sources(wire, reference=reference)
        check_snapshot(wire, Wire(client, peer, extended))
        if not reference and os.getenv("TABLE_SAMPLE_RECOVERY"):
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"], extended)
            for sql, rows in stable.items():
                assert run_rows(wire, sql) == rows, sql
        print("Table sampling passed", "extended" if extended else "simple")


if __name__ == "__main__":
    main()
