#!/usr/bin/env python3
"""Check result descriptions and valid rows before a Simple Query error."""

from struct import pack

from compat import pg_diff_runner as runner


def check_row_delivery(client, sock):
    # Each Execute is followed only by Flush. A client can consume this slice
    # before it requests more rows or sends Sync.
    def command(sql, tag, ready=b"I"):
        frames = client.simple_query(sock, sql)
        assert frames == [(b"C", tag + b"\0"), (b"Z", ready)], (sql[:100], frames[:1])

    def expect_rows(frames, expected, kinds):
        actual = b"".join(kind for kind, _ in frames)
        assert actual == kinds, (actual, kinds)
        assert client.data_row_values(frames) == expected

    table = "delivery_rows"
    text = [None, "", "NULL", "昆明", "x" * 16385]
    rows = list(enumerate(text, 1))
    command(f"CREATE TABLE {table}(id integer, label text)", b"CREATE TABLE")
    values = ",".join("(%d,%s)" % (i, "NULL" if v is None else "'" + v + "'") for i, v in rows)
    frames = client.simple_query(sock, f"INSERT INTO {table} VALUES {values} RETURNING id,label")
    encoded = [None if v is None else v.encode() for v in text]
    expect_rows(frames, [[str(i).encode(), v] for i, v in enumerate(encoded, 1)], b"TDDDDDCZ")
    assert frames[-2:] == [(b"C", b"INSERT 0 5\0"), (b"Z", b"I")]

    command("BEGIN", b"BEGIN", b"T")
    sql = f"SELECT id,label FROM {table} ORDER BY id".encode()
    bind = b"rows\0\0" + pack("!HHHHH", 0, 0, 2, 1, 0)
    typed = client.typed
    setup = typed(b"P", b"\0" + sql + b"\0\0\0") + typed(b"B", bind) + typed(b"D", b"Prows\0")

    def fetch(prefix, limit, stop_kind):
        sock.sendall(prefix + typed(b"E", b"rows\0" + pack("!I", limit)) + typed(b"H"))
        frames = []
        while True:
            kind, body = client.read_message(sock)
            assert kind != b"E", client.diagnostic_fields(body)
            frames.append((kind, body))
            if kind == stop_kind:
                return frames

    frames = fetch(setup, 2, b"s")
    expect_rows(frames, [[pack("!i", 1), None], [pack("!i", 2), b""]], b"12TDDs")
    assert [(c[0], c[3], c[6]) for c in client.row_description_fields(frames)] == [
        (b"id", 23, 1), (b"label", 25, 0)]
    assert frames[-1] == (b"s", b"")
    frames = fetch(b"", 0, b"C")
    expect_rows(frames, [[pack("!i", i), encoded[i - 1]] for i in (3, 4, 5)], b"DDDC")
    final_tag = frames[-1][1]
    assert final_tag.startswith(b"SELECT ") and final_tag.endswith(b"\0")
    sock.sendall(typed(b"S"))
    assert client.read_until_ready(sock) == [(b"Z", b"T")]
    command("COMMIT", b"COMMIT")
    command(f"INSERT INTO {table} VALUES (6,'tail'),(7,'error')", b"INSERT 0 2")
    failing = (f"WITH input AS (SELECT id,label FROM {table}) "
               "SELECT label,42/(7-id) AS quotient FROM input")
    frames = client.simple_query(sock, failing)
    prefix = [[v, str(42 // (7 - i)).encode()] for i, v in enumerate(encoded + [b"tail"], 1)]
    expect_rows(frames, prefix, b"TDDDDDDEZ")
    assert client.diagnostic_fields(frames[-2][1])[b"C"] == b"22012"
    assert frames[-1] == (b"Z", b"I")
    command(f"DROP TABLE {table}", b"DROP TABLE")
    return final_tag


def main(verify_table_reads=True):
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    sock = server["sock"]

    def query(sql, kinds, tags=(), rows=(), state=None, ready=b"I"):
        frames = client.simple_query(sock, sql)
        values, code, _, _, _ = runner.decode_wire_result(frames)
        actual_tags = tuple(body.rstrip(b"\0").decode() for kind, body in frames if kind == b"C")
        assert (b"".join(kind for kind, _ in frames), actual_tags, values, code, frames[-1]) == (
            kinds, tags, [list(row) for row in rows], state, (b"Z", ready)), (sql, frames)
        return frames

    table = "public.runtime_result_rows"
    count = f'SELECT count(10/divisor) AS "Rows examined" FROM {table}'
    projection = f"WITH input AS (SELECT id,label,divisor FROM {table}) " \
                 "SELECT id,label,CASE WHEN id>0 THEN 10/divisor ELSE id END AS quotient FROM input"
    direct = f"WITH input AS (SELECT id,label,divisor FROM {table}) " \
             "SELECT id,label,10/divisor AS quotient FROM input"
    prefix = (("1", "first", "5"), ("2", None, "2"))

    def empty_projection(sql, row_count, state=None, ready=b"I"):
        rows = ((),) * row_count
        described = state is None or row_count > 0
        kinds = b"T" if described else b""
        kinds += b"D" * row_count
        kinds += b"CZ" if state is None else b"EZ"
        tags = (f"SELECT {row_count}",) if state is None else ()
        frames = query(sql, kinds, tags, rows, state, ready)
        assert all(body == b"\0\0" for kind, body in frames if kind in (b"T", b"D")), (sql, frames)

    def table_reads():
        frames = client.simple_query(sock, "SELECT * FROM pg_catalog.pg_stat_tables")
        rows, state, _, fields, _ = runner.decode_wire_result(frames)
        assert state is None and frames[-1] == (b"Z", b"I"), frames
        row, = (row for row in rows if row[fields.index("relname")] == "runtime_result_rows")
        return tuple(int(row[fields.index(name)]) for name in ("seq_scan", "seq_tup_read"))

    def reader_role(enabled):
        sql = "SET ROLE runtime_result_reader" if enabled else "RESET ROLE"
        tag = b"SET\0" if enabled else b"RESET\0"
        value = b"off\0" if enabled else b"on\0"
        frames = client.simple_query(sock, sql)
        assert frames[0] == (b"C", tag) and frames[-1] == (b"Z", b"I"), (sql, frames)
        assert frames[1:-1] in ([], [(b"S", b"is_superuser\0" + value)]), (sql, frames)

    try:
        check_row_delivery(client, sock)
        query(f"CREATE TABLE {table}(id integer PRIMARY KEY,label varchar(12),divisor integer)",
              b"CZ", ("CREATE TABLE",))
        query(f"INSERT INTO {table} VALUES (1,'first',2),(2,NULL,5),(3,'bad',0),(4,'later',1)",
              b"CZ", ("INSERT 0 4",))

        frames = query(count, b"TEZ", state="22012")
        assert client.row_description_fields(frames) == [(b"Rows examined", 0, 0, 20, 8, -1, 0)], frames
        for sql, state in (
            (f"SELECT count(1/0) FROM {table}", "22012"),
            (f"SELECT count('bad'::integer) FROM {table}", "22P02"),
            (f"SELECT count(*) FILTER (WHERE 1/0>0) FROM {table}", "22012"),
            (f"SELECT count(missing_column) FROM {table}", "42703"),
            ("SELECT count(*) FROM missing_runtime_result_rows", "42P01"),
            (f"SELECT count(*) FROM {table}; garbage", "42601"),
        ):
            query(sql, b"EZ", state=state)

        frames = query(projection, b"TDDEZ", rows=prefix, state="22012")
        expected = [(b"id", 23, 4, -1, 0), (b"label", 1043, -1, 16, 0), (b"quotient", 23, 4, -1, 0)]
        assert [(field[0], *field[3:]) for field in client.row_description_fields(frames)] == expected, frames
        query(projection + " LIMIT 2", b"TDDCZ", ("SELECT 2",), rows=prefix)
        query(projection + " LIMIT 3", b"TDDEZ", rows=prefix, state="22012")
        query(projection + " LIMIT 0", b"TCZ", ("SELECT 0",))

        for body in (direct, direct.replace("AS (SELECT", "AS MATERIALIZED (SELECT", 1),
                     direct.replace("AS (SELECT", "AS NOT MATERIALIZED (SELECT", 1),
                     f"SELECT q.id,q.label,10/q.divisor AS quotient "
                     f"FROM (SELECT id,label,divisor FROM {table}) AS q"):
            query(body + " LIMIT 2", b"TDDCZ", ("SELECT 2",), rows=prefix)
            frames = query(body + " LIMIT 3", b"TDDEZ", rows=prefix, state="22012")
            assert [(field[0], *field[3:]) for field in client.row_description_fields(frames)] == expected, frames

        query(direct, b"TDDEZ", rows=prefix, state="22012")
        query(direct + " LIMIT 1 OFFSET 1", b"TDCZ", ("SELECT 1",), rows=prefix[1:])
        query(f"WITH input AS (SELECT id,divisor FROM {table}) "
              "SELECT count(*) FROM input WHERE 10/divisor>1", b"TEZ", state="22012")
        query(f"WITH input AS (SELECT id FROM {table}) SELECT count(1/0) FROM input",
              b"EZ", state="22012")
        for aggregate in ("sum", "avg"):
            query(f"WITH input AS (SELECT id FROM {table}) SELECT {aggregate}(1/0) FROM input",
                  b"EZ", state="22012")
        query(f"WITH input AS (SELECT id,divisor FROM {table}) SELECT sum(10/divisor) FROM input",
              b"TEZ", state="22012")
        query(f"WITH input AS (SELECT id,divisor FROM {table} WHERE id<3) "
              "SELECT sum(10/divisor) FROM input", b"TDCZ", ("SELECT 1",), (("7",),))
        query(f"SELECT b.id,q.label FROM {table} b CROSS JOIN LATERAL "
              "(WITH c AS (SELECT b.label AS label) SELECT label FROM c) q "
              "WHERE b.id<3 ORDER BY b.id", b"TDDCZ", ("SELECT 2",),
              (("1", "first"), ("2", None)))

        if verify_table_reads:
            before = table_reads()
            query(direct + " LIMIT 0", b"TCZ", ("SELECT 0",))
            assert table_reads() == before
            query(direct + " LIMIT 2", b"TDDCZ", ("SELECT 2",), rows=prefix)
            after = table_reads()
            assert after == (before[0] + 1, before[1] + 2), (before, after)
            frames = client.simple_query(sock, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) "
                                         + direct + " LIMIT 2")
            plan, state, _, _, tag = runner.decode_wire_result(frames)
            assert (state, tag, frames[-1]) == (None, "EXPLAIN", (b"Z", b"I")), frames
            assert any("Limit" in row[0] and "actual rows=2" in row[0] for row in plan), plan
            assert table_reads() == (after[0] + 1, after[1] + 2)

        for sql, cardinality in (
            ("SELECT", 1),
            ("SELECT ALL", 1),
            ("SELECT WHERE false", 0),
            ("SELECT OFFSET 1", 0),
            (f"SELECT FROM {table}", 4),
            (f"SELECT FROM {table} LIMIT 0", 0),
            (f"SELECT FROM {table} LIMIT 2 OFFSET 1", 2),
            (f"SELECT ALL FROM {table} WHERE id<3", 2),
            (f"SELECT FROM {table} ORDER BY id DESC FETCH FIRST 1 ROW ONLY", 1),
            (f"SELECT FROM {table} WHERE 10/divisor>0 LIMIT 2", 2),
            (f"WITH input AS (SELECT id FROM {table}) SELECT FROM input WHERE id<3", 2),
            (f"SELECT FROM (SELECT id FROM {table}) q WHERE id<3", 2),
            (f"SELECT FROM {table} UNION ALL SELECT FROM {table}", 8),
        ):
            empty_projection(sql, cardinality)
        empty_projection(f"SELECT FROM {table} WHERE 10/divisor>0", 2, state="22012")
        empty_projection(f"WITH input AS (SELECT id,divisor FROM {table}) "
                         "SELECT FROM input WHERE 10/divisor>0", 2, state="22012")
        for sql, state in (
            (f"SELECT DISTINCT FROM {table}", "42601"),
            (f"SELECT DISTINCT ON (id) FROM {table}", "42601"),
            (f"SELECT id, FROM {table}", "42601"),
            (f"SELECT FROM {table} ORDER BY 1", "42P10"),
            (f"SELECT FROM {table} WHERE 1/0>0", "22012"),
        ):
            empty_projection(sql, 0, state=state)
        query(f"SELECT count(*) FROM (SELECT FROM {table} WHERE id<3) q",
              b"TDCZ", ("SELECT 1",), (("2",),))
        query(f"WITH input AS (SELECT FROM {table} WHERE id<3) SELECT count(*) FROM input",
              b"TDCZ", ("SELECT 1",), (("2",),))
        if verify_table_reads:
            before = table_reads()
            empty_projection(f"SELECT FROM {table} LIMIT 0", 0)
            assert table_reads() == before
            empty_projection(f"SELECT FROM {table} LIMIT 2 OFFSET 1", 2)
            assert table_reads() == (before[0] + 1, before[1] + 3)

        acl_table = "public.runtime_result_acl"
        query(f"CREATE TABLE {acl_table}(id integer, note text)", b"CZ", ("CREATE TABLE",))
        query(f"INSERT INTO {acl_table} VALUES (1,'visible'),(2,'hidden')",
              b"CZ", ("INSERT 0 2",))
        query("CREATE ROLE runtime_result_reader", b"CZ", ("CREATE ROLE",))
        reader_role(True)
        empty_projection(f"SELECT FROM {acl_table}", 0, state="42501")
        reader_role(False)
        query(f"GRANT SELECT(id) ON {acl_table} TO runtime_result_reader", b"CZ", ("GRANT",))
        reader_role(True)
        empty_projection(f"SELECT FROM {acl_table}", 2)
        empty_projection(f"SELECT FROM {acl_table} WHERE id=1", 1)
        empty_projection(f"SELECT FROM {acl_table} WHERE note IS NOT NULL", 0, state="42501")
        reader_role(False)
        query(f"GRANT SELECT ON {acl_table} TO runtime_result_reader", b"CZ", ("GRANT",))
        query(f"ALTER TABLE {acl_table} ENABLE ROW LEVEL SECURITY", b"CZ", ("ALTER TABLE",))
        query(f"CREATE POLICY runtime_result_policy ON {acl_table} "
              "TO runtime_result_reader USING (id=1)", b"CZ", ("CREATE POLICY",))
        reader_role(True)
        empty_projection(f"SELECT FROM {acl_table}", 1)
        empty_projection(f"SELECT FROM {acl_table} LIMIT 0", 0)
        empty_projection(f"SELECT FROM {acl_table} WHERE id=2", 0)
        reader_role(False)
        query(f"DROP TABLE {acl_table}", b"CZ", ("DROP TABLE",))
        query("DROP ROLE runtime_result_reader", b"CZ", ("DROP ROLE",))

        query(f"INSERT INTO {table} VALUES (9,'rolled back',2); {count}; "
              f"INSERT INTO {table} VALUES (10,'unreached',2)", b"CTEZ", ("INSERT 0 1",), state="22012")
        query(f"SELECT count(*) FROM {table}", b"TDCZ", ("SELECT 1",), (("4",),))
        array_query = "SELECT 10/v AS quotient FROM unnest(ARRAY[2,5,0]) AS u(v)"
        array_prefix = (("5",), ("2",))
        query(array_query + " LIMIT 2", b"TDDCZ", ("SELECT 2",), array_prefix)
        query(f"INSERT INTO {table} VALUES (11,'rolled back',2); {array_query}; "
              f"INSERT INTO {table} VALUES (12,'unreached',2)",
              b"CTDDEZ", ("INSERT 0 1",), array_prefix, state="22012")
        query(f"SELECT count(*) FROM {table}", b"TDCZ", ("SELECT 1",), (("4",),))
        query("BEGIN", b"CZ", ("BEGIN",), ready=b"T")
        query("SAVEPOINT runtime_failure", b"CZ", ("SAVEPOINT",), ready=b"T")
        query(projection, b"TDDEZ", rows=prefix, state="22012", ready=b"E")
        query(f"SELECT count(*) FROM {table}", b"EZ", state="25P02", ready=b"E")
        query("ROLLBACK TO SAVEPOINT runtime_failure", b"CZ", ("ROLLBACK",), ready=b"T")
        query(f"SELECT count(*) FROM {table}", b"TDCZ", ("SELECT 1",), (("4",),), ready=b"T")
        query("COMMIT", b"CZ", ("COMMIT",))

        typed = client.typed
        sock.sendall(typed(b"P", b"\0" + count.encode() + b"\0" + pack("!H", 0)) +
                     typed(b"B", b"\0\0" + pack("!HHH", 0, 0, 0)) + typed(b"D", b"P\0") +
                     typed(b"E", b"\0" + pack("!I", 0)) + typed(b"S"))
        frames = client.read_until_ready(sock)
        assert b"".join(kind for kind, _ in frames) == b"12TEZ", frames
        assert runner.decode_wire_result(frames)[1] == "22012" and frames[-1] == (b"Z", b"I"), frames
        query(f"SELECT count(*) FROM {table}", b"TDCZ", ("SELECT 1",), (("4",),))
    finally:
        runner.stop_ours(server)
    print("[SIMPLE QUERY RUNTIME RESULT] result description, row prefix and transaction checks passed")


if __name__ == "__main__":
    main()
