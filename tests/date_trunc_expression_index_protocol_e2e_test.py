#!/usr/bin/env python3
"""Exercise date_trunc B-tree keys across SQL, catalog, writes and recovery."""

from datetime import date, timedelta
import json
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from date_bin_protocol_e2e_test import binary_time
from pg_get_indexdef_protocol_e2e_test import definition, relation_oid
from session_setting_functions_protocol_e2e_test import Wire


def date_trunc_node(field, attnum, timestamp_type, typmod=-1, zone=None):
    def const(value):
        encoded = value.encode()
        size = 4 + len(encoded)
        data = (size << (2 if sys.byteorder == "little" else 0)).to_bytes(4, sys.byteorder) + encoded
        return ("{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 :constbyval false "
                f":constisnull false :location -1 :constvalue {size} [ "
                + " ".join(str(byte if byte < 128 else byte - 256) for byte in data) + " ]}")

    column = (f"{{VAR :varno 1 :varattno {attnum} :vartype {timestamp_type} :vartypmod {typmod} :varcollid 0 "
              f":varnullingrels (b) :varlevelsup 0 :varreturningtype 0 :varnosyn 1 :varattnosyn {attnum} :location -1}}")
    args = f"{const(field)} {column}" + (f" {const(zone)}" if zone else "")
    function = 1284 if zone else 2020
    return (f"({{FUNCEXPR :funcid {function} :funcresulttype {timestamp_type} :funcretset false "
            f":funcvariadic false :funcformat 0 :funccollid 0 :inputcollid 100 :args ({args}) :location -1}})")


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
        host, port = "127.0.0.1", server["port"]
    wire = Wire(client, sock)
    table = "trunc_expr_" + uuid.uuid4().hex[:10]
    local_index, zone_index = table + "_local", table + "_zone"
    local = 'pg_catalog.date_trunc(\'day\', "Local Time")'
    zoned = "date_trunc('day', z, 'America/New_York')"
    local_day = "timestamp '2024-03-10 00:00:00'"
    zone_day = "timestamptz '2024-03-10 05:00:00+00'"
    matches_local, matches_zone = f"{local} = {local_day}", f"{zoned} = {zone_day}"
    checks = 0

    def query(sql, *, rows=(), fields=None, tag=None, ready=b"I", state=None, mode=None):
        nonlocal checks
        active = mode or wire
        frames = active.send_statements(sql)
        active.check(sql, frames, rows=rows, fields=fields, ready=ready, state=state,
                     tag=tag if tag or state else f"SELECT {len(rows)}")
        checks += 1
        return frames

    def command(sql, tag, ready=b"I"):
        query(sql, tag=tag, ready=ready)

    def ids(condition, expected, *, candidates=None, ready=b"I", mode=None):
        nonlocal checks
        sql = f"SELECT id FROM {table} WHERE {condition} ORDER BY id"
        query(sql, rows=[(str(i),) for i in expected], fields=[("id", 23)], ready=ready, mode=mode)
        if reference:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + sql)
        result, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(result) == 1 and frames[-1] == (b"Z", ready), (sql, state, message)
        nodes = [json.loads(result[0][0])["plan"]]
        index_reads = []
        for node in nodes:
            nodes.extend(node.get("children", []))
            if node.get("usedIndex") == "true":
                index_reads.append((node["nodeType"], node["actualRows"]))
        expected_reads = [] if candidates is None else [("TemporalExpressionIndexScan", candidates)]
        assert index_reads == expected_reads, (sql, nodes)
        checks += 1

    def catalog_definition(index, expression, node, result_type, includes=()):
        oid = relation_oid(wire, index)
        tail = f" INCLUDE ({', '.join(includes)})" if includes else ""
        definition(wire, oid, f"CREATE INDEX {index} ON public.{table} USING btree ({expression})" + tail)
        definition(wire, oid, expression, ",1,true")
        fields = [("attname", 19), ("atttypid", 26), ("atttypmod", 23)]
        row = ("date_trunc", str(result_type), "-1")
        attrs = f"SELECT attname, atttypid, atttypmod FROM pg_catalog.pg_attribute WHERE attrelid='{oid}' AND attnum=1"
        query(attrs, rows=[row], fields=fields)
        sql = f"SELECT indexprs, indpred FROM pg_catalog.pg_index WHERE indexrelid='{oid}'"
        frames = query(sql, rows=[(node, None)], fields=[("indexprs", 194), ("indpred", 194)])
        assert client.row_description_fields(frames) == [
            (b"indexprs", 2610, 20, 194, -1, -1, 0), (b"indpred", 2610, 21, 194, -1, -1, 0)
        ], frames
        return oid

    try:
        command("SET TIME ZONE 'UTC'", "SET")
        command(f'CREATE TABLE {table}(id int, "Local Time" timestamp(3), z timestamptz, '
                "d date, pad char(900) NOT NULL DEFAULT 'x')", "CREATE TABLE")
        command(f"CREATE INDEX {local_index} ON {table} ({local}) INCLUDE (id)", "CREATE INDEX")
        query(f"CREATE INDEX {table}_stable ON {table} (date_trunc('day',z))", state="42P17")
        query(f"CREATE INDEX {table}_cast ON {table} (date_trunc('day',d,'UTC'))", state="42P17")
        query(f"CREATE INDEX {table}_missing ON {table} (date_trunc('day',missing_ts))", state="42703")
        seed = [
            (1, "2024-03-10 12:17:51.234", "2024-03-10 06:11:00+00"),
            (2, "2024-03-09 23:59:59.999", "2024-03-10 04:59:59.999999+00"),
            (3, "2024-03-11 01:00:00", "2024-03-11 03:59:59.999999+00"),
            (4, "2024-03-11 02:30:00", "2024-03-11 04:00:00+00"),
            (5, None, None), (6, "-infinity", "-infinity"), (7, "infinity", "infinity"),
            (8, "2024-11-03 01:30:00", "2024-11-03 05:30:00+00"),
            (9, "2024-11-03 01:30:00", "2024-11-03 06:30:00+00"),
        ]
        for i in range(240):
            day = date(2060, 1, 1) + timedelta(days=i)
            seed.append((100 + i, f"{day} 10:20:30", f"{day} 10:20:30+00"))
        null = r"\N"
        payload = "".join(f"{i}\t{plain or null}\t{instant or null}\n" for i, plain, instant in seed).encode()
        begin_copy(client, sock, f'COPY {table}(id,"Local Time",z) FROM STDIN', columns=3)
        sock.sendall(wire.packet(b"d", payload) + wire.packet(b"c"))
        wire.check("copy timestamps", finish_simple_copy(client, sock), tag=f"COPY {len(seed)}")

        command(f"CREATE INDEX {zone_index} ON {table} (({zoned}))", "CREATE INDEX")
        command(f"CREATE INDEX {table}_partial ON {table} (date_trunc('week',z,'UTC')) WHERE id=1", "CREATE INDEX")
        command(f"ANALYZE {table}", "ANALYZE")
        ids(matches_local, [1], candidates=1)
        ids(matches_zone, [1, 3], candidates=2)
        ids(f"{zone_day} = {zoned}", [1, 3], candidates=2)
        ids(f"{zoned} >= {zone_day} AND {zoned} < timestamptz '2024-03-11 04:00:00+00'", [1, 3], candidates=2)
        ids(f"{zoned} = timestamptz '2024-03-10 05:00:00.000001+00'", [], candidates=0)
        ids(f"{zoned} < timestamptz '2024-03-10 05:00:00+00'", [2, 6], candidates=2)
        ids(f"{local} = timestamp 'infinity'", [7], candidates=1)
        ids(f"{zoned} = timestamptz '-infinity'", [6], candidates=1)
        ids(f"{local} IS NULL", [5])
        ids("date_trunc('day',z,'UTC') = timestamptz '2024-03-10 00:00:00+00'", [1, 2])
        ids("date_trunc('week',z,'UTC') = timestamptz '2024-03-04 00:00:00+00'", [1, 2])
        fold = "date_trunc('hour',z,'America/New_York') = timestamptz '2024-11-03 06:00:00+00'"
        ids(fold, [9])
        command(f"CREATE INDEX {table}_hour ON {table} (date_trunc('hour',z,'America/New_York'))", "CREATE INDEX")
        ids(fold, [9], candidates=1)
        command(f"CREATE INDEX {table}_offset ON {table} (date_trunc('day'::text,z,'+05:45'::text))", "CREATE INDEX")
        ids("date_trunc('day',z,'+05:45') = timestamptz '2024-03-10 05:45:00+00'", [1, 3, 4], candidates=3)

        command("BEGIN", "BEGIN", b"T")
        command(f"CREATE INDEX {table}_copy ON {table} (({zoned}))", "CREATE INDEX", b"T")
        command("ROLLBACK", "ROLLBACK")
        query(f"SELECT oid FROM pg_catalog.pg_class WHERE relname='{table}_copy' AND relkind='i'",
              fields=[("oid", 26)])

        local_oid = catalog_definition(local_index, 'date_trunc(\'day\'::text, "Local Time")',
                                       date_trunc_node("day", 2, 1114, 3), 1114, ("id",))
        zone_oid = catalog_definition(zone_index, "date_trunc('day'::text, z, 'America/New_York'::text)",
                                      date_trunc_node("day", 3, 1184, zone="America/New_York"), 1184)
        owner = relation_oid(wire, table)
        query(f"SELECT refobjsubid, deptype FROM pg_depend WHERE classid=1259 AND objid='{zone_oid}' "
              f"AND refclassid=1259 AND refobjid='{owner}' AND refobjsubid>0",
              rows=[("3", "a")], fields=[("refobjsubid", 23), ("deptype", 18)])

        command("SET TIME ZONE 'Asia/Tokyo'", "SET")
        extended = Wire(client, wire.sock, extended=True)
        ids(matches_zone, [1, 3], candidates=2, mode=extended)
        sql = f"SELECT id FROM {table} WHERE {zoned} = $1 ORDER BY id"
        name = b"trunc_expression_index"
        frames = wire.exchange(wire.parse(sql, name, (1184,)) + wire.packet(b"D", b"S" + name + b"\0") +
                               wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HI", 1, 1184)], frames
        for binary in (False, True):
            value = binary_time("2024-03-10 05:00:00") if binary else b"2024-03-10 05:00:00+00"
            frames = wire.exchange(wire.bind(name, (value,), input_formats=(int(binary),)) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check(sql, frames, rows=[("1",), ("3",)], tag="SELECT 2", fields=[("id", 23)])

        shadow = table + "_shadow"
        command(f"CREATE SCHEMA {shadow}", "CREATE SCHEMA")
        command(f"CREATE FUNCTION {shadow}.date_trunc(text,timestamp) RETURNS timestamp LANGUAGE SQL IMMUTABLE "
                "AS $$SELECT timestamp '2100-01-01'$$", "CREATE FUNCTION")
        command(f"SET search_path TO {shadow},pg_catalog,public", "SET")
        ids('date_trunc(\'day\', "Local Time") = timestamp \'2024-03-10\'', [])
        ids(matches_local, [1], candidates=1)
        command("SET search_path TO pg_catalog,public", "SET")

        command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        ids(matches_zone, [1, 3], candidates=2, ready=b"T")
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            Wire(client, peer).command(f"UPDATE {table} SET z='2024-03-12 08:45:00+00' WHERE id=3", "UPDATE 1")
        ids(matches_zone, [1, 3], ready=b"T")
        command("COMMIT", "COMMIT")
        ids(matches_zone, [1], candidates=1)
        ids(f"{zoned} = timestamptz '2024-03-12 04:00:00+00'", [3], candidates=1)

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT index_write", "SAVEPOINT", b"T")
        command(f"DELETE FROM {table} WHERE id=1", "DELETE 1", b"T")
        ids(matches_zone, [], ready=b"T")
        command("ROLLBACK TO index_write", "ROLLBACK", b"T")
        command(f"UPDATE {table} SET z=NULL WHERE id=1", "UPDATE 1", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        ids(matches_zone, [1], candidates=1)
        ids(matches_local, [1], candidates=1)
        command(f"REINDEX INDEX {zone_index}", "REINDEX")
        command(f"REINDEX TABLE {table}", "REINDEX")
        ids(matches_zone, [1], candidates=1)

        command(f'ALTER TABLE {table} RENAME COLUMN "Local Time" TO "Renamed Time"', "ALTER TABLE")
        renamed = matches_local.replace("Local Time", "Renamed Time")
        ids(renamed, [1], candidates=1)
        assert relation_oid(wire, local_index) == local_oid
        definition(wire, local_oid, 'date_trunc(\'day\'::text, "Renamed Time")', ",1,true")
        command(f'ALTER TABLE {table} DROP COLUMN "Renamed Time"', "ALTER TABLE")
        definition(wire, local_oid, None)
        command(f"DROP INDEX {zone_index}", "DROP INDEX")
        definition(wire, zone_oid, None)
        ids(matches_zone, [1])
        print(f"{checks} date_trunc expression index checks passed "
              f"({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
