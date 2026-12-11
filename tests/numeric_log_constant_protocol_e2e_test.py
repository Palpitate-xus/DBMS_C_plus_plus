#!/usr/bin/env python3
"""Planning errors precede metadata; row-dependent errors keep their prefix."""
import socket
import struct
import sys
import uuid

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
    owner = "log_fold_" + uuid.uuid4().hex[:12]
    data, empty = owner + ".values_", owner + ".empty_"
    checks = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, kinds=None, ready=b"I", message=None):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, tag=tag or (None if state else "SELECT " + str(len(rows))),
                   state=state, ready=ready)
        if kinds is not None:
            assert b"".join(kind for kind, _ in frames) == kinds, (sql, frames, kinds)
        if message is not None:
            actual = runner.decode_wire_result(frames)[2]
            assert actual.removesuffix(f" (SQLSTATE {state})") == message, (sql, actual)
        checks += 1

    failure = "cannot take logarithm of a negative number"
    zero = "cannot take logarithm of zero"
    neg = "pg_catalog.ln(-1::numeric)"
    numeric_field = [("v", 1700)]
    try:
        query("CREATE SCHEMA " + owner, tag="CREATE SCHEMA")
        query(f"CREATE TABLE {data} (id int,n numeric)", tag="CREATE TABLE")
        query(f"CREATE TABLE {empty} (id int,n numeric)", tag="CREATE TABLE")
        query(f"INSERT INTO {data} VALUES (1,1),(2,-2),(3,4)", tag="INSERT 0 3")

        for expression, error in ((neg, failure), ("ln('-1'::numeric)", failure),
                                  ('"pg_catalog"."ln"(-1::double precision)', failure),
                                  ("log(0::numeric,-1::numeric)", zero), ("log10(0::double precision)", zero),
                                  ("log(0)", zero), ("ln('-Infinity'::numeric)", failure)):
            for clause in ("", f" FROM {empty}", f" FROM {data} WHERE false", f" FROM {data} LIMIT 0"):
                query(f"SELECT {expression} AS v" + clause, state="2201E", kinds=b"EZ", message=error)
        query("SELECT log(1,1) AS v", state="22012", kinds=b"EZ", message="division by zero")
        query("SELECT ln('bad') AS v", state="22P02", kinds=b"EZ")
        query("SELECT ln(2::numeric) OVER () AS v", state="42809", kinds=b"EZ")
        query(f"SELECT CASE WHEN false THEN {neg} ELSE 2.00 END AS v", [("2.00",)], numeric_field, kinds=b"TDCZ")
        query(f"SELECT COALESCE(2.00,{neg}) AS v", [("2.00",)], numeric_field, kinds=b"TDCZ")
        query(f"SELECT COALESCE(NULL::numeric,{neg}) AS v", state="2201E", kinds=b"EZ")
        query(f"SELECT CASE WHEN id=999 THEN {neg} ELSE 2.00 END AS v FROM {data}", state="2201E", kinds=b"EZ")
        query(f"SELECT id,ln(n) AS v FROM {data}", [("1", "0.0000000000000000")],
              [("id", 23), ("v", 1700)], state="2201E", kinds=b"TDEZ", message=failure)
        query(f"SELECT id,ln(n) AS v FROM {data} ORDER BY id", fields=[("id", 23), ("v", 1700)],
              state="2201E", kinds=b"TEZ", message=failure)
        query(f"SELECT ln(n) AS v FROM {data} WHERE id=2 LIMIT 0", fields=numeric_field, kinds=b"TCZ")
        query(f"SELECT ln(n) AS v FROM {empty}", fields=numeric_field, kinds=b"TCZ")
        query("SELECT ln(NULL::numeric) AS v", [(None,)], numeric_field)
        query("SELECT log(2,8) AS v", [("3.0000000000000000",)], numeric_field)
        query("SELECT ln(8) AS v", [("2.0794415416798357",)], [("v", 701)])
        query("SELECT ln('2') AS v", [("0.6931471805599453",)], [("v", 701)])
        query("SELECT log('NaN'::numeric,-1::numeric) AS v", [("NaN",)], numeric_field)

        # Parse/Describe still describes the statement, without evaluating
        # its result. Bind/Execute together report the error on both engines;
        # the exact extended-protocol stage is intentionally not conflated.
        for name, sql, inferred, inputs in ((b"constant_ln", "SELECT ln(-1::numeric) AS v", (), ()),
                                             (b"parameter_ln", "SELECT ln($1::numeric) AS v", (1700,), (b"-1",))):
            parse = wire.parse(sql, name, (0,) if inferred else ())
            desc = wire.packet(b"D", b"S" + name + b"\0")
            frames = wire.exchange(parse + desc + wire.packet(b"S"))
            assert b"".join(kind for kind, _ in frames) == b"1tTZ", frames
            assert frames[1][1] == struct.pack("!H", len(inferred)) + b"".join(struct.pack("!I", oid) for oid in inferred), frames
            assert client.row_description_fields(frames) == [(b"v", 0, 0, 1700, -1, -1, 0)], frames
            checks += 1
            frames = wire.exchange(wire.bind(name, inputs) + wire.execute() + wire.packet(b"S"))
            wire.check(sql, frames, tag=None, state="2201E")
            assert not any(kind == b"D" or kind == b"C" for kind, _ in frames), frames
            checks += 1
        frames = wire.exchange(wire.bind(b"parameter_ln", (b"2",)) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        wire.check("positive numeric parameter after prior failure", frames, rows=[("0.6931471805599453",)], fields=numeric_field)
        checks += 1
        for name, sql, input_oid, output_oid in (
            (b"log_input_implicit", "SELECT ln($1) AS v", 701, 701),
            (b"log_input_cast", "SELECT ln(CAST($1 AS smallint)) AS v", 21, 701),
            (b"log_input_base", "SELECT log(2,$1) AS v", 1700, 1700),
        ):
            frames = wire.exchange(wire.parse(sql, name, (0,)) + wire.packet(b"D", b"S"+name+b"\0") + wire.packet(b"S"))
            assert b"".join(kind for kind, _ in frames) == b"1tTZ" and frames[1][1] == struct.pack("!HI", 1, input_oid), (sql, frames)
            assert client.row_description_fields(frames)[0][:4] == (b"v", 0, 0, output_oid), (sql, frames)
            checks += 1

        query(f"CREATE SEQUENCE {owner}.effects", tag="CREATE SEQUENCE")
        query(f"CREATE FUNCTION {owner}.ln(numeric) RETURNS numeric LANGUAGE SQL VOLATILE "
              f"AS $$ SELECT nextval('{owner}.effects')::numeric + $1 $$", tag="CREATE FUNCTION")
        query(f"SET search_path TO {owner},pg_catalog", tag="SET")
        query("SELECT ln(-1::numeric) AS v WHERE false", fields=numeric_field, kinds=b"TCZ")
        query("SELECT ln(-1::numeric) AS v", [("0",)], numeric_field)
        query(f"SELECT currval('{owner}.effects') AS v", [("1",)], [("v", 20)])
        query(f"SELECT {neg} AS v", state="2201E", kinds=b"EZ")
        query("SET search_path TO pg_catalog,public", tag="SET")

        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_calc", tag="SAVEPOINT", ready=b"T")
        query(f"INSERT INTO {data} VALUES (4,8)", tag="INSERT 0 1", ready=b"T")
        query(f"SELECT {neg} AS v FROM {data} LIMIT 0", state="2201E", kinds=b"EZ", ready=b"E")
        query("ROLLBACK TO before_calc", tag="ROLLBACK", ready=b"T")
        query(f"SELECT count(*) AS v FROM {data}", [("3",)], [("v", 20)], ready=b"T")
        query("COMMIT", tag="COMMIT")
        print(f"{checks} checks passed for constant logarithm planning and row-dependent errors.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
