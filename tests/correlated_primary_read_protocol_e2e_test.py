#!/usr/bin/env python3
"""Check correlated primary-key reads and their visibility through both protocols."""

from contextlib import ExitStack
from hashlib import sha256
import json
import socket
import struct
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


LOOKUP = """SELECT o.seq,(SELECT i.note FROM lookup_read_inner i WHERE o.wanted=i.id) AS note
    FROM lookup_read_outer o ORDER BY o.seq"""
INITIAL = [("1", "NULL"), ("2", None), ("3", "minimum"), ("4", None), ("5", None)]


def with_predicate(predicate):
    return LOOKUP.replace("o.wanted=i.id", predicate)


def scan_counts(wire):
    rows, state, message, _, _ = runner.decode_wire_result(wire.send_statements("SELECT * FROM pg_stat_tables"))
    assert state is None, message
    row = next(row for row in rows if row[0] == "lookup_read_inner")
    return tuple(map(int, row[1:5]))


def assert_scans(wire, before, expected):
    after = scan_counts(wire)
    assert tuple(new - old for old, new in zip(before, after)) == expected, (before, after)


def check_integer_descriptor(wire):
    sql = LOOKUP.replace("i.note", "i.qty").replace("AS note", "AS qty")
    rows = [("1", None), ("2", None), ("3", "3"), ("4", None), ("5", None)]
    wire.query(sql, rows=rows, tag="SELECT 5", fields=[("seq", 23), ("qty", 23)])
    if not wire.extended:
        return

    name = b"read_quantities"
    messages = wire.exchange(wire.parse(sql, name) + wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
    assert [kind for kind, _ in messages] == [b"1", b"t", b"T", b"Z"], messages
    source, scalar = wire.client.row_description_fields(messages)
    assert source[0] == b"seq" and source[1] > 0 and source[2:] == (1, 23, 4, -1, 0), source
    assert scalar == (b"qty", 0, 0, 23, 4, -1, 0), scalar

    messages = wire.exchange(wire.bind(name, result_format=1) + wire.describe_portal() +
                             wire.execute() + wire.packet(b"S"))
    assert [kind for kind, _ in messages] == [b"2", b"T", *([b"D"] * 5), b"C", b"Z"], messages
    assert wire.client.row_description_fields(messages) == [source[:-1] + (1,), scalar[:-1] + (1,)]
    assert wire.client.data_row_values(messages) == [
        [struct.pack("!i", int(seq)), None if qty is None else struct.pack("!i", int(qty))] for seq, qty in rows
    ]
    assert messages[-2:] == [(b"C", b"SELECT 5\0"), (b"Z", b"I")], messages

    varchar_sql = LOOKUP.replace("i.note", "i.note::varchar(8)")
    messages = wire.exchange(wire.parse(varchar_sql) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
    assert [kind for kind, _ in messages] == [b"1", b"t", b"T", b"Z"], messages
    assert wire.client.row_description_fields(messages)[1] == (b"note", 0, 0, 1043, -1, 12, 0), messages

    filtered = sql.replace("ORDER BY", "WHERE o.seq >= $1 ORDER BY")
    messages = wire.exchange(wire.parse(filtered, oids=(23,)) + wire.bind(arguments=(b"3",)) +
                             wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    wire.check(filtered, messages, rows=rows[2:], tag="SELECT 3", fields=[("seq", 23), ("qty", 23)])


def check_reused_lookup(wire, reference):
    # Alternate repeated keys with misses and NULL so a rescan cannot return
    # the preceding invocation's row or stop after its end of input.
    wire.command("""INSERT INTO lookup_read_outer VALUES
        (6,'9223372036854775806'),(7,NULL),(8,'-9223372036854775808')""", "INSERT 0 3")
    repeated = [*INITIAL, ("6", "NULL"), ("7", None), ("8", "minimum")]
    wire.query(LOOKUP, rows=repeated, tag="SELECT 8", fields=[("seq", 23), ("note", 25)])
    if not reference:
        explain = "EXPLAIN (ANALYZE, FORMAT JSON) " + LOOKUP
        messages = wire.send_statements(explain)
        rows, state, detail, _, tag = runner.decode_wire_result(messages)
        assert (state, tag) == (None, "EXPLAIN"), (state, detail, tag)

        def nodes(node):
            yield node
            for child in node.get("children", ()):
                yield from nodes(child)

        plan = json.loads(rows[0][0])["plan"]
        scans = [node for node in nodes(plan)
                 if node["nodeType"] == "TypedEqualityScan(table=lookup_read_inner, col=id)"]
        # The counter records next() calls, including end-of-stream probes.
        assert len(scans) == 1 and scans[0]["actualRows"] >= 5 and scans[0]["actualLoops"] >= 8, plan
    if wire.extended:
        name = b"lookup_repeat_execution"
        sql = LOOKUP.replace("ORDER BY", "WHERE o.seq >= $1 ORDER BY")
        messages = wire.exchange(wire.parse(sql, name, oids=(23,)) + wire.packet(b"S"))
        assert messages == [(b"1", b""), (b"Z", b"I")], messages

        def execute(start, expected, ready):
            messages = wire.exchange(wire.bind(name, arguments=(str(start).encode(),)) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check(sql, messages, rows=expected, tag=f"SELECT {len(expected)}",
                       fields=[("seq", 23), ("note", 25)], ready=ready)

        execute(6, repeated[5:], b"I")
        wire.command("BEGIN", "BEGIN", b"T")
        wire.command("UPDATE lookup_read_inner SET note='changed' WHERE id='9223372036854775806'::bigint",
                     "UPDATE 1", b"T")
        execute(6, [("6", "changed"), *repeated[6:]], b"T")
        wire.command("ROLLBACK", "ROLLBACK")
        execute(7, repeated[6:], b"I")
    wire.command("DELETE FROM lookup_read_outer WHERE seq>=6", "DELETE 3")


def check_filtered_lookup(wire, reference):
    fields = [("seq", 23), ("note", 25)]
    by_quantity = [("1", None), *INITIAL[1:]]
    by_note = [INITIAL[0], *((seq, None) for seq, _ in INITIAL[1:])]
    for predicate, rows in (
        ("i.qty>=2 AND (i.note IS NOT NULL AND i.id=o.wanted)", by_quantity),
        ("i.id=o.wanted AND i.note='NULL'", by_note),
    ):
        if not reference:
            before = scan_counts(wire)
        wire.query(with_predicate(predicate), rows=rows, tag="SELECT 5", fields=fields)
        if not reference:
            assert_scans(wire, before, (0, 0, 4, 3))

    # An equality inside OR does not limit the candidates to the current key.
    sql = with_predicate("i.id=o.wanted OR i.qty=3").replace("ORDER BY", "WHERE o.seq=4 ORDER BY")
    wire.query(sql, rows=[("4", "minimum")], tag="SELECT 1", fields=fields)

    if wire.extended:
        name = b"lookup_filtered"
        sql = with_predicate("i.qty >= $1 AND i.id=o.wanted")
        messages = wire.exchange(wire.parse(sql, name, oids=(23,)) + wire.packet(b"S"))
        assert messages == [(b"1", b""), (b"Z", b"I")], messages
        for minimum, expected in ((b"2", by_quantity), (b"4", [(seq, None) for seq, _ in INITIAL]),
                                  (b"1", INITIAL)):
            if not reference:
                before = scan_counts(wire)
            messages = wire.exchange(wire.bind(name, arguments=(minimum,)) + wire.describe_portal() +
                                     wire.execute() + wire.packet(b"S"))
            wire.check(sql, messages, rows=expected, tag="SELECT 5", fields=fields)
            if not reference:
                assert_scans(wire, before, (0, 0, 4, 3))

    if not reference:
        # In this executor, UNKNOWN on the left of AND still evaluates the
        # right side. Do not optimize away its sequence calls or errors.
        wire.command("CREATE SEQUENCE lookup_filter_calls START WITH 10", "CREATE SEQUENCE")
        null_key = " WHERE o.seq=5 ORDER BY"
        sql = with_predicate("i.id=o.wanted AND nextval('lookup_filter_calls')>0")
        wire.query(sql.replace(" ORDER BY", null_key), rows=[("5", None)], tag="SELECT 1", fields=fields)
        wire.query("SELECT nextval('lookup_filter_calls')", rows=[("13",)])
        sql = with_predicate("i.id=o.wanted AND 1/(i.qty-i.qty)>0")
        wire.query(sql.replace(" ORDER BY", null_key), tag=None, state="22012")


def check_lookup_after_write(wire, reference):
    large_note = "".join(sha256(str(i).encode()).hexdigest() for i in range(160))
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command(f"""UPDATE lookup_read_inner SET note='{large_note}'
        WHERE id='-9223372036854775808'::bigint""", "UPDATE 1", b"T")
    for seq, note in ((1, "NULL"), (2, None), (3, large_note), (4, None), (5, None)):
        before = scan_counts(wire) if not reference else None
        wire.query(f"""MERGE INTO lookup_read_outer t USING (VALUES ({seq})) s(seq)
            ON t.seq=s.seq WHEN MATCHED THEN UPDATE SET wanted=t.wanted
            RETURNING t.seq,(SELECT i.note FROM lookup_read_inner i WHERE i.id=t.wanted) AS note""",
            rows=[(str(seq), note)], tag="MERGE 1", fields=[("seq", 23), ("note", 25)], ready=b"T")
        if not reference:
            if seq <= 3:
                assert_scans(wire, before, (0, 0, 1, 1))
            elif seq == 5:
                assert_scans(wire, before, (0, 0, 0, 0))
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(LOOKUP, rows=INITIAL, tag="SELECT 5")


def exercise(wire, peer, reference):
    q = wire.command
    q("CREATE TABLE lookup_read_outer(seq int PRIMARY KEY,wanted bigint)", "CREATE TABLE")
    q("""INSERT INTO lookup_read_outer VALUES (1,'9223372036854775806'),(2,'9223372036854775807'),
        (3,'-9223372036854775808'),(4,99),(5,NULL)""", "INSERT 0 5")
    q("CREATE TABLE lookup_read_inner(id bigint PRIMARY KEY,note text,qty int)", "CREATE TABLE")
    q("""INSERT INTO lookup_read_inner VALUES ('9223372036854775806','NULL',1),
        ('9223372036854775807',NULL,2), ('-9223372036854775808','minimum',3)""", "INSERT 0 3")

    def lookup(rows=INITIAL, ready=b"I"):
        wire.query(LOOKUP, rows=rows, tag="SELECT 5", fields=[("seq", 23), ("note", 25)], ready=ready)

    if not reference:
        before = scan_counts(wire)
    lookup()
    if not reference:
        # Four keys reach the index, including the absent key. The NULL key
        # causes neither an index probe nor a table scan.
        assert_scans(wire, before, (0, 0, 4, 3))
    check_lookup_after_write(wire, reference)
    check_reused_lookup(wire, reference)
    check_filtered_lookup(wire, reference)

    wire.query("""SELECT o.seq,(SELECT count(*) FROM lookup_read_inner i WHERE i.id=o.wanted) AS n
        FROM lookup_read_outer o ORDER BY o.seq""", tag="SELECT 5",
        rows=[("1", "1"), ("2", "1"), ("3", "1"), ("4", "0"), ("5", "0")],
        fields=[("seq", 23), ("n", 20)])
    wire.query("""SELECT o.seq,EXISTS(SELECT 1 FROM lookup_read_inner i WHERE i.id=o.wanted) AS present
        FROM lookup_read_outer o ORDER BY o.seq""", tag="SELECT 5",
        rows=[("1", "t"), ("2", "t"), ("3", "t"), ("4", "f"), ("5", "f")],
        fields=[("seq", 23), ("present", 16)])
    q("CREATE SEQUENCE lookup_read_calls START WITH 100", "CREATE SEQUENCE")
    wire.query("""SELECT o.seq,(SELECT nextval('lookup_read_calls') FROM lookup_read_inner i WHERE i.id=o.wanted) AS n
        FROM lookup_read_outer o ORDER BY o.seq""", tag="SELECT 5",
        rows=[("1", "100"), ("2", "101"), ("3", "102"), ("4", None), ("5", None)],
        fields=[("seq", 23), ("n", 20)])
    wire.query("SELECT nextval('lookup_read_calls')", rows=[("103",)])
    q("CREATE TABLE lookup_read_duplicate(id bigint,note text)", "CREATE TABLE")
    q("INSERT INTO lookup_read_duplicate VALUES ('9223372036854775806','a'),('9223372036854775806','b')",
      "INSERT 0 2")
    wire.query(LOOKUP.replace("lookup_read_inner", "lookup_read_duplicate"), tag=None, state="21000")
    q("INSERT INTO lookup_read_duplicate VALUES (NULL,'empty key')", "INSERT 0 1")
    wire.query("""SELECT o.seq,(SELECT i.note FROM lookup_read_duplicate i
        WHERE i.id IS NOT DISTINCT FROM o.wanted) AS note FROM lookup_read_outer o WHERE o.seq=5""",
        tag="SELECT 1", rows=[("5", "empty key")], fields=[("seq", 23), ("note", 25)])

    q("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query("SELECT seq FROM lookup_read_outer WHERE seq=1", rows=[("1",)], ready=b"T")
    peer.command("UPDATE lookup_read_inner SET note='now' WHERE id='9223372036854775806'::bigint", "UPDATE 1")
    if not reference:
        before = scan_counts(wire)
    lookup(ready=b"T")
    if not reference:
        assert_scans(wire, before, (2, 6, 2, 2))
        before = scan_counts(wire)
    filtered = with_predicate("i.note='NULL' AND i.id=o.wanted")
    wire.query(filtered, rows=[INITIAL[0], *((seq, None) for seq, _ in INITIAL[1:])], tag="SELECT 5", ready=b"T")
    if not reference:
        assert_scans(wire, before, (2, 6, 2, 2))
    q("ROLLBACK", "ROLLBACK")
    lookup([("1", "now"), *INITIAL[1:]])

    peer.command("BEGIN", "BEGIN", b"T")
    peer.command("UPDATE lookup_read_inner SET id=99 WHERE id='9223372036854775806'::bigint",
                 "UPDATE 1", b"T")
    lookup([("1", "now"), *INITIAL[1:]])
    peer.command("ROLLBACK", "ROLLBACK")

    q("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", b"T")
    if not reference:
        before = scan_counts(wire)
    lookup([("1", "now"), *INITIAL[1:]], b"T")
    if not reference:
        assert_scans(wire, before, (5, 15, 0, 0))
    q("ROLLBACK", "ROLLBACK")

    q("BEGIN", "BEGIN", b"T")
    q("UPDATE lookup_read_inner SET note='own write' WHERE id='9223372036854775806'::bigint", "UPDATE 1", b"T")
    lookup([("1", "own write"), *INITIAL[1:]], b"T")
    q("ROLLBACK", "ROLLBACK")
    lookup([("1", "now"), *INITIAL[1:]])

    for sql, tag in (
        ("CREATE ROLE lookup_read_user", "CREATE ROLE"),
        ("GRANT SELECT ON lookup_read_outer TO lookup_read_user", "GRANT"),
        ("GRANT SELECT (id,note) ON lookup_read_inner TO lookup_read_user", "GRANT"),
        ("ALTER TABLE lookup_read_inner ENABLE ROW LEVEL SECURITY", "ALTER TABLE"),
        ("CREATE POLICY lookup_read_visible ON lookup_read_inner FOR SELECT TO lookup_read_user USING (id<0)",
         "CREATE POLICY"),
    ):
        q(sql, tag)
    if not reference:
        before = scan_counts(wire)
    q("SET ROLE lookup_read_user", "SET")
    lookup([("1", None), *INITIAL[1:]])
    wire.query(LOOKUP.replace("i.note", "i.qty"), tag=None, state="42501")
    q("RESET ROLE", "RESET")
    if not reference:
        assert scan_counts(wire)[2] == before[2]
        before = scan_counts(wire)
    q("SET ROLE lookup_read_user", "SET")
    null_only = LOOKUP.replace("ORDER BY", "WHERE o.seq=5 ORDER BY")
    wire.query(null_only, rows=[("5", None)], tag="SELECT 1", fields=[("seq", 23), ("note", 25)])
    wire.query(null_only.replace("i.note", "i.qty"), tag=None, state="42501")
    wire.query(null_only.replace("o.wanted=i.id", "o.wanted=i.id AND i.qty>=1"), tag=None, state="42501")
    q("RESET ROLE", "RESET")
    if not reference:
        assert_scans(wire, before, (1, 1, 0, 0))
        before = scan_counts(wire)
    q("CREATE ROLE lookup_table_reader", "CREATE ROLE")
    q("GRANT SELECT ON lookup_read_outer,lookup_read_inner TO lookup_table_reader", "GRANT")
    q("CREATE POLICY lookup_table_visible ON lookup_read_inner FOR SELECT TO lookup_table_reader USING (id<0)",
      "CREATE POLICY")
    q("SET ROLE lookup_table_reader", "SET")
    check_integer_descriptor(wire)
    lookup([("1", None), *INITIAL[1:]])
    q("RESET ROLE", "RESET")
    if not reference:
        assert scan_counts(wire)[2] == before[2]


def main():
    args = set(sys.argv[1:])
    assert args <= {"--reference18", "--extended"}, args
    reference = "--reference18" in args
    extended = "--extended" in args
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()

            def connect():
                sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
                stack.callback(sock.close)
                client.startup_reference(sock, user, database, password)
                return sock

            first, second = connect(), connect()
            runner.verify_reference_version(client, first)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            first = server["sock"]
            second = socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout())
            stack.callback(second.close)
            client.startup(second, "alice", "info")
        exercise(Wire(client, first, extended), Wire(client, second, extended), reference)
    print(f"Correlated primary-key reads passed ({'PostgreSQL 18.6' if reference else 'local'})")


if __name__ == "__main__":
    main()
