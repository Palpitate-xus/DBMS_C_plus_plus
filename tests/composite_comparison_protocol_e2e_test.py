"""Compare named SQL records by their live typed fields in both wire formats."""
import argparse
import socket
import struct
import uuid
from compat import pg_diff_runner as runner


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reference18", action="store_true")
    ap.add_argument("--observe", action="store_true")
    flags = ap.parse_args()
    client = runner.load_protocol_client()
    server = None
    suffix = "rec_cmp_" + uuid.uuid4().hex[:10]
    errors = []
    if flags.reference18:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def sql(raw):
        return raw.replace("fixture", suffix)

    def check(value, label):
        if not value:
            errors.append(label)
            if not flags.observe:
                raise AssertionError(label)

    def ddl(statement, ready=b"I"):
        packets = client.simple_query(sock, sql(statement))
        _, state, msg, _, tag, _ = runner.decode_wire_result(packets, include_types=True)
        if state or packets[-1] != (b"Z", ready):
            raise AssertionError((statement,state,msg,tag,packets))

    def result(expression, wanted, error=None, oid=16, ready=b"I"):
        statement = "SELECT " + expression + " AS value"
        packets = client.simple_query(sock, sql(statement))
        actual = runner.decode_wire_result(packets, include_types=True)
        expect = ([[wanted]], None, ["value"], "SELECT 1", [oid])
        check((actual[0], actual[1], actual[3], actual[4], actual[5]) == expect if error is None
              else actual[1] == error, (expression, actual, error or expect))
        check(packets[-1] == (b"Z", ready), (expression, packets))
        print(expression, repr(actual), flush=True)

    def binary_bool(expression, value, error=None, arg=None):
        typed = client.typed
        types = struct.pack("!H", 0) if arg is None else struct.pack("!HI", 1, 23)
        parameter = struct.pack("!H", 0) if arg is None else struct.pack("!Hii", 1, 4, arg)
        formats = struct.pack("!H", 0) if arg is None else struct.pack("!HH", 1, 1)
        spi = (typed(b"P", b"\0" + sql("SELECT "+expression+" AS value").encode() + b"\0" + types)
               + typed(b"D", b"S\0")
               + typed(b"B", b"\0\0" + formats + parameter + struct.pack("!HH",1,1))
               + typed(b"D", b"P\0")
               + typed(b"E", b"\0" + struct.pack("!I",0))
               + typed(b"S", b""))
        sock.sendall(spi)
        packets = client.read_until_ready(sock)
        base = [b"1", b"t", b"T", b"2", b"T"]
        expect = base + ([b"E",b"Z"] if error else [b"D",b"C",b"Z"])
        check([mark for mark, _ in packets] == expect, (expression, packets))
        if [mark for mark, _ in packets] != expect:
            return
        desc = lambda fmt: struct.pack("!H",1)+b"value\0"+struct.pack("!IhIhiH",0,0,16,1,-1,fmt)
        check(packets[1][1] == types, (expression, packets))
        check((packets[2][1],packets[4][1]) == (desc(0),desc(1)), (expression, packets))
        if error:
            check(runner.decode_wire_result(packets)[1] == error, (expression, packets))
        else:
            expected = struct.pack("!Hi",1,-1) if value is None else struct.pack("!HiB",1,1,int(value))
            check(packets[5] == (b"D", expected), (expression, packets))
            check(packets[6] == (b"C", b"SELECT 1\0"), (expression, packets))
        check(packets[-1] == (b"Z", b"I"), (expression, packets))
        print("binary", expression, error or value, flush=True)

    created = False
    try:
        ddl("CREATE SCHEMA fixture")
        created = True
        ddl("CREATE TYPE fixture.item AS (id int, removed text, note text)")
        ddl("ALTER TYPE fixture.item DROP ATTRIBUTE removed")
        ddl("CREATE TYPE fixture.peer AS (num int, description text)")
        ddl("CREATE TYPE fixture.bad_type AS (id int, note int)")
        ddl("CREATE TYPE fixture.extra_width AS (id int, note text, other int)")
        ddl("CREATE TYPE fixture.unordered AS (id int, payload json)")
        ddl("CREATE TYPE fixture.outer AS (item fixture.item, active boolean)")

        for lhs_op, rhs, value in [
            ("<", "ROW(10,NULL)::fixture.item", "t"),
            ("<=", "ROW(2,NULL)::fixture.item", "t"),
            ("=", "ROW(2,NULL)::fixture.peer", "t"),
            ("<>", "ROW(2,'')::fixture.item", "t"),
            (">", "ROW(2,'a')::fixture.item", "t"),
            (">=", "ROW(2,NULL)::fixture.peer", "t"),
            ("<", "ROW(2,'a')::fixture.item", "f"),
            ("=", "NULL::fixture.item", None),
            ("=", "ROW(2,NULL)::fixture.bad_type", None),
            ("=", "ROW(2,NULL,NULL)::fixture.extra_width", None),
            ("<", "ROW(10,1)::fixture.bad_type", "t"),
            ("<", "ROW(10,NULL,NULL)::fixture.extra_width", "t"),
        ]:
            error = "42804" if value is None and "ROW" in rhs else None
            result(f"ROW(2,NULL)::fixture.item {lhs_op} {rhs}", value, error)
        result("ROW(2,NULL::text)=ROW(2,NULL::text)", None)
        result("ROW(2,NULL)::fixture.item=ROW(2,NULL::text)", "t")
        result("CAST(ROW(2,NULL) AS fixture.item) < ROW(10,NULL)::fixture.item", "t")
        result("ROW(2,NULL)::fixture.item IS DISTINCT FROM NULL::fixture.peer", "t")
        result("ROW(2,NULL)::fixture.unordered < ROW(10,NULL)::fixture.unordered", "t")
        result("ROW(2,NULL)::fixture.unordered < ROW(2,NULL)::fixture.unordered", None, "42883")
        result("ROW(2,NULL)::fixture.unordered = ROW(2,NULL)::fixture.unordered", None, "42883")
        result("ROW(ROW(2,NULL)::fixture.item,true)::fixture.outer < ROW(ROW(10,NULL)::fixture.item,false)::fixture.outer", "t")

        ddl("CREATE TYPE fixture.vals AS (s smallint, n numeric(12,2), x double precision)")
        result("ROW(2,10.40,'NaN')::fixture.vals > ROW(2,10.4,'Infinity')::fixture.vals", "t")
        ddl("CREATE TYPE fixture.short_text AS (v varchar(5))")
        ddl("CREATE TYPE fixture.long_text AS (v varchar(10))")
        result("ROW('10')::fixture.short_text < ROW('2')::fixture.long_text", "t")
        ddl("CREATE DOMAIN fixture.checked_int AS integer CHECK (VALUE > 0)")
        ddl("CREATE TYPE fixture.checks AS (v fixture.checked_int)")
        ddl("CREATE TYPE fixture.plain AS (v int)")
        result("ROW(2)::fixture.checks < ROW(10)::fixture.checks", "t")
        result("ROW(2)::fixture.checks = ROW(2)::fixture.plain", None, "42804")
        ddl("CREATE TYPE fixture.words AS ENUM ('z', 'a')")
        ddl("CREATE TYPE fixture.word AS (v fixture.words)")
        result("ROW('z')::fixture.word < ROW('a')::fixture.word", "t")
        ddl("CREATE TYPE fixture.list AS (v int[])")
        result("ROW(ARRAY[1,NULL])::fixture.list > ROW(ARRAY[1,9])::fixture.list", "t")
        result("ROW(ARRAY[2])::fixture.list < ROW(ARRAY[10])::fixture.list", "t")
        ddl("CREATE TYPE fixture.reference AS (v regtype)")
        result("ROW('integer'::regtype)::fixture.reference < ROW('text'::regtype)::fixture.reference", "t")
        ddl("CREATE SEQUENCE fixture.calls")
        ddl("CREATE TYPE fixture.counter AS (id int, tick bigint)")
        result("ROW(2,nextval('fixture.calls'))::fixture.counter < ROW(10,nextval('fixture.calls'))::fixture.counter", "t")
        result("currval('fixture.calls')", "2", oid=20)
        binary_bool("ROW(2,NULL)::fixture.item < ROW(10,NULL)::fixture.item", True)
        binary_bool("ROW(2,NULL)::fixture.item < ROW(2,'a')::fixture.item", False)
        binary_bool("NULL::fixture.item = ROW(2,NULL)::fixture.item", None)
        binary_bool("ROW(CASE WHEN nextval('fixture.calls') > 0 THEN 2 ELSE 0 END,NULL)::fixture.item = ROW(2,NULL)::fixture.bad_type", None, "42804")

        ddl("CREATE FUNCTION fixture.pass_item(x fixture.item) RETURNS fixture.item LANGUAGE SQL "
            "IMMUTABLE STRICT AS $$SELECT x$$")
        result("fixture.pass_item(ROW(2,NULL)::fixture.item) IS NOT DISTINCT FROM ROW(2,NULL)::fixture.peer", "t")
        binary_bool("fixture.pass_item(ROW($1,NULL)::fixture.item) < ROW(10,NULL)::fixture.item", True, arg=2)
        query = "SELECT i FROM (VALUES (10),(2),(3)) AS t(i) ORDER BY ROW(i,NULL)::fixture.item"
        ordered = runner.decode_wire_result(client.simple_query(sock, sql(query)), include_types=True)
        check((ordered[0], ordered[1], ordered[3], ordered[4], ordered[5]) ==
              ([["2"], ["3"], ["10"]], None, ["i"], "SELECT 3", [23]), ordered)

        count = 192
        ddl("CREATE TABLE fixture.sort_rows (id integer PRIMARY KEY, note text)")
        ddl(f"INSERT INTO fixture.sort_rows SELECT i, CASE WHEN i%5=0 THEN NULL ELSE repeat('ab,c',150) END "
            f"FROM generate_series(1,{count}) AS i")
        expected_order = sorted(range(1, count + 1), key=lambda i: (i % 17, i % 5 == 0, i))
        sort_sql = sql("SELECT id FROM fixture.sort_rows ORDER BY ROW(id%17,note)::fixture.item,id")
        for budget in ("64kB", "16MB"):
            ddl(f"SET work_mem='{budget}'")
            ordered = runner.decode_wire_result(client.simple_query(sock, sort_sql), include_types=True)
            check((ordered[0], ordered[1], ordered[3], ordered[4], ordered[5]) ==
                  ([[str(i)] for i in expected_order], None, ["id"], f"SELECT {count}", [23]), (budget, ordered))
            print("ordered composite fields with work_mem", budget, flush=True)
            if budget == "64kB":
                typed = client.typed
                sock.sendall(typed(b"P", b"\0" + sort_sql.encode() + b"\0\0\0")
                             + typed(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1))
                             + typed(b"D", b"P\0") + typed(b"E", b"\0\0\0\0\0") + typed(b"S", b""))
                ordered_wire = client.read_until_ready(sock)
                kinds = [mark for mark, _ in ordered_wire]
                check(kinds == [b"1", b"2", b"T"] + [b"D"] * count + [b"C", b"Z"], kinds)
                if b"T" in kinds:
                    fields = client.row_description_fields(ordered_wire)
                    check([(name, oid, size, modifier, fmt) for name, _, _, oid, size, modifier, fmt in fields] ==
                          [(b"id", 23, 4, -1, 1)], fields)
                check([value for mark, value in ordered_wire if mark == b"D"] ==
                      [struct.pack("!Hii", 1, 4, i) for i in expected_order], (budget, kinds))
                check(ordered_wire[-2:] == [(b"C", f"SELECT {count}\0".encode()), (b"Z", b"I")], kinds)
        ties_query = sql("SELECT id FROM fixture.sort_rows ORDER BY ROW(id%17,note)::fixture.item "
                         "FETCH FIRST 1 ROW WITH TIES")
        ties = runner.decode_wire_result(client.simple_query(sock, ties_query), include_types=True)
        peer_ids = [i for i in expected_order if i % 17 == 0 and i % 5 != 0]
        check((sorted(int(row[0]) for row in ties[0]), ties[1], ties[3], ties[4], ties[5]) ==
              (peer_ids, None, ["id"], f"SELECT {len(peer_ids)}", [23]), ties)
        ddl("RESET work_mem")

        ddl("CREATE TYPE fixture.changing AS (v integer)")
        identity_sql = sql("SELECT 'fixture.changing'::regtype::oid")
        original_oid = runner.decode_wire_result(client.simple_query(sock, identity_sql))[0]
        ddl("BEGIN", b"T")
        ddl("SAVEPOINT before_attribute", b"T")
        ddl("ALTER TYPE fixture.changing ADD ATTRIBUTE second integer", b"T")
        result("ROW(1,2)::fixture.changing < ROW(1,10)::fixture.changing", "t", ready=b"T")
        ddl("ROLLBACK TO SAVEPOINT before_attribute", b"T")
        result("ROW(2)::fixture.changing < ROW(10)::fixture.changing", "t", ready=b"T")
        ddl("COMMIT")
        ddl("ALTER TYPE fixture.changing ADD ATTRIBUTE second integer")
        if server:
            prior = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != prior
        result("ROW(1,2)::fixture.changing < ROW(1,10)::fixture.changing", "t")
        restarted_oid = runner.decode_wire_result(client.simple_query(sock, identity_sql))[0]
        check(restarted_oid == original_oid and len(original_oid) == 1 and int(original_oid[0][0]) > 0,
              (original_oid, restarted_oid))
    finally:
        try:
            if created and not server:
                ddl("ROLLBACK")
                ddl("DROP SCHEMA fixture CASCADE")
        finally:
            if server:
                runner.stop_ours(server)
            else:
                sock.close()
    print(f"composite comparison differences: {len(errors)}")
    for err in errors:
        print(repr(err))
    raise SystemExit(bool(errors))


if __name__ == "__main__":
    main()
