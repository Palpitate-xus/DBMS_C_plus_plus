#!/usr/bin/env python3
"""Advisory function binding and effects, also runnable against PostgreSQL 18."""
import socket
import time
from contextlib import closing

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def connect_peer(review):
    if review.server is None:
        host, port, user, database, password = review.runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=15)
        review.client.startup_reference(sock, user, database, password)
    else:
        sock = socket.create_connection(("127.0.0.1", review.server["port"]), timeout=15)
        review.client.startup(sock, "alice", "info")
    return sock


def scalar(wire, call, value="", oid=2278, ready=b"I"):
    wire.query(f"SELECT {call} AS result", rows=[(value,)], fields=[("result", oid)], ready=ready)


def available(peer, key, expected):
    # The peer probe must not leave a session lock behind.
    scalar(peer, f"pg_try_advisory_xact_lock({key})", "t" if expected else "f", 16)


def signatures(wire, peer):
    for call, state in (
        ("pg_try_advisory_lock(2147483648,0)", "42883"),
        ("pg_advisory_lock(3::bigint,4)", "42883"),
        ("pg_advisory_lock(2::text)", "42883"),
        ("pg_advisory_lock(2147483648::integer)", "22003"),
        ("pg_advisory_lock('bad')", "22P02"),
        ("pg_advisory_unlock_all(3)", "42883"),
        ("pg_try_advisory_xact_lock()", "42883"),
    ):
        wire.query("SELECT " + call, tag=None, state=state)
    scalar(wire, "pg_advisory_lock(NULL)", None)
    scalar(wire, "pg_try_advisory_lock(0, NULL::integer)", None, 16)
    available(peer, "0,0", True)
    wire.query("SELECT pg_advisory_lock(12) WHERE false", rows=[], tag="SELECT 0",
               fields=[("pg_advisory_lock", 2278)])
    available(peer, 12, True)
    scalar(wire, "pg_catalog.pg_try_advisory_lock(10+2)", "t", 16)
    available(peer, 12, False)
    scalar(wire, "pg_advisory_unlock(12::smallint)", "t", 16)
    available(peer, 12, True)
    scalar(wire, "pg_advisory_lock('  8   ')")
    scalar(wire, "pg_catalog.pg_advisory_unlock(8)", "t", 16)
    wire.query("SELECT pg_try_advisory_xact_lock(90),pg_try_advisory_xact_lock_shared(5,7)",
               rows=[("t", "t")], fields=[("pg_try_advisory_xact_lock", 16),
                                          ("pg_try_advisory_xact_lock_shared", 16)])
    available(peer, 90, True)
    available(peer, "5,7", True)


def unlock_warnings(wire):
    for suffix, mode in (("", "ExclusiveLock"), ("_shared", "ShareLock")):
        for key in ("99", "99,0"):
            name = "pg_advisory_unlock" + suffix
            sql = f"SELECT {name}({key})"
            messages = wire.send_statements(sql)
            warnings = [wire.client.diagnostic_fields(body) for kind, body in messages if kind == b"N"]
            assert [(d[b"S"], d[b"C"], d[b"M"]) for d in warnings] == [
                (b"WARNING", b"01000", f"you don't own a lock of type {mode}".encode())], messages
            kinds = [kind for kind, _ in messages]
            assert b"".join(kinds) == (b"12TNDCZ" if wire.extended else b"TNDCZ"), messages
            wire.check(sql, [(kind, body) for kind, body in messages if kind != b"N"],
                       rows=[("f",)], fields=[(name, 16)])

    # A precision warning is produced by analysis. Only the failed unlock
    # belongs between RowDescription and DataRow, even in the same query.
    sql = "SELECT CAST(NULL AS timetz(7)) AS clock, pg_advisory_unlock(99) AS ok"
    messages = wire.send_statements(sql)
    assert b"".join(k for k, _ in messages) == (b"N12TNDCZ" if wire.extended else b"NTNDCZ"), messages
    assert [wire.client.diagnostic_fields(v)[b"C"] for k, v in messages if k == b"N"] == [
        b"22023", b"01000"], messages
    wire.check(sql, [(k, v) for k, v in messages if k != b"N"],
               rows=[(None, "f")], fields=[("clock", 1266), ("ok", 16)])

    sql = "SELECT pg_advisory_unlock(99) AS a, pg_advisory_unlock_shared(99) AS b"
    messages = wire.send_statements(sql)
    assert b"".join(k for k, _ in messages) == (b"12TNNDCZ" if wire.extended else b"TNNDCZ"), messages
    wire.check(sql, [(k, v) for k, v in messages if k != b"N"],
               rows=[("f", "f")], fields=[("a", 16), ("b", 16)])


def effects(wire, peer):
    for suffix in ("LIMIT 0", "OFFSET 1"):
        wire.query("SELECT pg_advisory_lock(31) " + suffix, tag="SELECT 0",
                   fields=[("pg_advisory_lock", 2278)])
        available(peer, 31, suffix == "LIMIT 0")
        if suffix == "OFFSET 1":
            scalar(wire, "pg_advisory_unlock(31)", "t", 16)
    scalar(wire, "CASE WHEN false THEN pg_try_advisory_lock(31) ELSE false END", "f", 16)
    available(peer, 31, True)
    wire.query("SELECT pg_try_advisory_lock(42) FROM (VALUES(1),(2)) AS t(x)",
               rows=[("t",), ("t",)], tag="SELECT 2", fields=[("pg_try_advisory_lock", 16)])
    for free in (False, True):
        scalar(wire, "pg_advisory_unlock(42)", "t", 16)
        available(peer, 42, free)
    for key in ("9223372036854775807", "-9223372036854775808", "-2147483648,2147483647"):
        scalar(wire, f"pg_advisory_lock({key})")
        scalar(wire, f"pg_advisory_unlock({key})", "t", 16)
    wire.query("CREATE TABLE bad_advisory (i int, x boolean GENERATED ALWAYS AS "
               "(pg_try_advisory_lock(i)) STORED)", tag=None, state="42P17")
    wire.command("CREATE FUNCTION public.pg_try_advisory_lock(integer) RETURNS integer "
                 "LANGUAGE SQL AS $$ SELECT 77 $$", "CREATE FUNCTION")
    scalar(wire, "pg_try_advisory_lock(9)", "77", 23)
    available(peer, 9, True)
    scalar(wire, "pg_catalog.pg_try_advisory_lock(9)", "t", 16)
    available(peer, 9, False)
    scalar(wire, "pg_advisory_unlock(9)", "t", 16)
    wire.command("DROP FUNCTION public.pg_try_advisory_lock(integer)", "DROP FUNCTION")


def overload_resolution(wire, peer):
    # The integer overload beats an implicit cast to bigint even when
    # pg_catalog comes first. Recheck after each transactional DDL change.
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SET LOCAL search_path TO pg_catalog, public", "SET", b"T")
    scalar(wire, "pg_try_advisory_lock(51)", "t", 16, b"T")
    wire.command("CREATE FUNCTION public.pg_try_advisory_lock(k integer) RETURNS integer "
                 "LANGUAGE SQL AS $$ SELECT k + 100 $$", "CREATE FUNCTION", b"T")
    scalar(wire, "pg_try_advisory_lock(52)", "152", 23, b"T")
    wire.command("""DO $$ BEGIN
        FOR k IN 53..54 LOOP PERFORM pg_try_advisory_lock(k); END LOOP;
    END $$""", "DO", b"T")
    wire.command("SAVEPOINT original_function", "SAVEPOINT", b"T")
    wire.command("CREATE OR REPLACE FUNCTION public.pg_try_advisory_lock(k integer) RETURNS integer "
                 "LANGUAGE SQL AS $$ SELECT k + 200 $$", "CREATE FUNCTION", b"T")
    scalar(wire, "pg_try_advisory_lock(52)", "252", 23, b"T")
    wire.command("DROP FUNCTION public.pg_try_advisory_lock(integer)", "DROP FUNCTION", b"T")
    scalar(wire, "pg_try_advisory_lock(55)", "t", 16, b"T")
    wire.command("ROLLBACK TO SAVEPOINT original_function", "ROLLBACK", b"T")
    scalar(wire, "pg_try_advisory_lock(52)", "152", 23, b"T")

    # For equal signatures, the first schema wins. Check both the
    # descriptor and value so a cached builtin cannot mask a stored call.
    wire.command("CREATE FUNCTION public.abs(k integer) RETURNS text "
                 "LANGUAGE SQL AS $$ SELECT 'user'::text $$", "CREATE FUNCTION", b"T")
    for args, value in (("k bigint", 71), ("k integer, j integer", 72)):
        wire.command(f"CREATE FUNCTION public.pg_try_advisory_lock({args}) RETURNS integer "
                     f"LANGUAGE SQL AS $$ SELECT {value} $$", "CREATE FUNCTION", b"T")
    scalar(wire, "abs(-7)", "7", 23, b"T")
    scalar(wire, "pg_try_advisory_lock(56::bigint)", "t", 16, b"T")
    scalar(wire, "pg_try_advisory_lock(56,1)", "t", 16, b"T")
    wire.command("SET LOCAL search_path TO public, pg_catalog", "SET", b"T")
    scalar(wire, "abs(-7)", "user", 25, b"T")
    scalar(wire, "pg_try_advisory_lock(57::bigint)", "71", 23, b"T")
    scalar(wire, "pg_try_advisory_lock(57,1)", "72", 23, b"T")
    scalar(wire, "pg_catalog.abs(-7)", "7", 23, b"T")
    scalar(wire, "pg_catalog.pg_try_advisory_lock(58)", "t", 16, b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    scalar(wire, "pg_try_advisory_lock(59)", "t", 16)

    # Session locks survive rollback. Probe after releasing the DDL lock,
    # then check that each builtin ran exactly once and no user call locked.
    for key in (52, 53, 54, 57, "57,1"):
        available(peer, key, True)
    for key in (51, 55, 56, "56,1", 58, 59):
        available(peer, key, False)
        scalar(wire, f"pg_advisory_unlock({key})", "t", 16)
        available(peer, key, True)


def describe(wire, peer):
    messages = wire.exchange(wire.parse("SELECT pg_advisory_lock(32)") +
                             wire.packet(b"D", b"S\0") + wire.packet(b"S"))
    assert [kind for kind, _ in messages] == [b"1", b"t", b"T", b"Z"], messages
    assert messages[-1] == (b"Z", b"I")
    available(peer, 32, True)


def anonymous_blocks(wire, peer):
    wire.command("DO $$ DECLARE k int := 81; BEGIN PERFORM pg_advisory_lock(k); "
                 "IF FOUND THEN PERFORM pg_advisory_lock(82); END IF; END $$", "DO")
    for key in (81, 82):
        available(peer, key, False)
        scalar(wire, f"pg_advisory_unlock({key})", "t", 16)
        available(peer, key, True)

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("DO $$ BEGIN PERFORM pg_advisory_xact_lock(81); END $$", "DO", b"T")
    available(peer, 81, False)
    wire.command("COMMIT", "COMMIT")
    available(peer, 81, True)
    wire.command("CREATE TABLE do_results(id int PRIMARY KEY)", "CREATE TABLE")
    wire.query("""DO $$ BEGIN
        INSERT INTO do_results VALUES(123);
        PERFORM pg_advisory_xact_lock(81);
        PERFORM pg_advisory_lock(82);
        PERFORM 1 / 0;
    END $$""", tag=None, state="22012")
    available(peer, 81, True)
    available(peer, 82, False)
    scalar(wire, "pg_advisory_unlock(82)", "t", 16)
    wire.query("SELECT id FROM do_results", tag="SELECT 0", fields=[("id", 23)])
    wire.command("DROP TABLE do_results", "DROP TABLE")


def boolean_effects(wire, peer):
    for suffix, result in (("AND false", "f"), ("OR true", "t"),
                           ("AND (2=3)", "f"), ("OR (2=2)", "t"),
                           ("AND pg_try_advisory_lock(82) AND false", "f")):
        scalar(wire, "pg_try_advisory_lock(81) " + suffix, result, 16)
        available(peer, 81, True)
        available(peer, 82, True)
    wire.query("SELECT pg_try_advisory_lock(81) AND false FROM (VALUES (1)) AS t(k)",
               rows=[("f",)], fields=[("?column?", 16)])
    available(peer, 81, True)
    for suffix, result in (("AND NULL", None), ("OR NULL", "t"),
                           ("AND true", "t"), ("OR false", "t")):
        scalar(wire, "pg_try_advisory_lock(81) " + suffix, result, 16)
        available(peer, 81, False)
        scalar(wire, "pg_advisory_unlock(81)", "t", 16)

    # Binding and errors from planning the left operand still precede pruning.
    for first, state in (("pg_advisory_lock(81)", "42804"), ("missing_predicate(81)", "42883"),
                         ("(1/0 = 0)", "22012")):
        wire.query(f"SELECT {first} AND false", tag=None, state=state)
    available(peer, 81, True)
    scalar(wire, "false AND (1/0 = 0)", "f", 16)


def routines(wire, peer):
    wire.command("""CREATE FUNCTION take_key(k integer) RETURNS boolean LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_lock(k);
            RETURN FOUND;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION take_pair(k integer) RETURNS boolean LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock_shared(k, -1);
            RETURN pg_try_advisory_lock_shared(k, 1);
        END $$""", "CREATE FUNCTION")
    wire.command("BEGIN", "BEGIN", b"T")
    scalar(wire, "take_key(9811)", "t", 16, b"T")
    wire.command("SAVEPOINT sp", "SAVEPOINT", b"T")
    scalar(wire, "take_pair(9811)", "t", 16, b"T")
    available(peer, "9811,-1", False)
    available(peer, "9811,1", False)
    wire.command("ROLLBACK TO SAVEPOINT sp", "ROLLBACK", b"T")
    available(peer, "9811,-1", True)
    available(peer, "9811,1", False)
    wire.command("ROLLBACK", "ROLLBACK")
    available(peer, 9811, False)
    scalar(wire, "pg_advisory_unlock(9811)", "t", 16)
    scalar(wire, "pg_advisory_unlock_shared(9811,1)", "t", 16)
    available(peer, 9811, True)
    available(peer, "9811,1", True)
    scalar(wire, "take_pair(9811)", "t", 16)
    available(peer, "9811,-1", True)
    available(peer, "9811,1", False)
    scalar(wire, "pg_advisory_unlock_all()")
    available(peer, "9811,1", True)


def wait_limits(review, wire, peer):
    scalar(wire, "pg_advisory_lock_shared(9761)")
    peer.command("SET lock_timeout = '60ms'", "SET")
    peer.query("SELECT pg_advisory_lock(9761)", tag=None, state="55P03")
    peer.command("RESET lock_timeout", "RESET")
    peer.command("SET statement_timeout = '120ms'", "SET")
    peer.query("SELECT pg_advisory_xact_lock(9761)", tag=None, state="57014")
    peer.command("RESET statement_timeout", "RESET")
    if review.server is not None:
        rows, error, _, _, _ = review.runner.decode_wire_result(
            wire.send_statements("SELECT * FROM pg_locks"))
        assert error is None
        assert [row for row in rows if row[0] == "advisory"] == [
            ["advisory", "info", "bigint:9761", "ShareLock", "t"]], rows
    scalar(wire, "pg_advisory_unlock_shared(9761)", "t", 16)
    available(peer, 9761, True)


def triggers(review, wire, peer):
    wire.command("CREATE TABLE lock_target(id integer)", "CREATE TABLE")
    wire.command("INSERT INTO lock_target VALUES (1)", "INSERT 0 1")
    wire.command("""CREATE FUNCTION on_clear() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(9812);
            RETURN NULL;
        END $$""", "CREATE FUNCTION")
    wire.command("CREATE TRIGGER lock_on_clear BEFORE TRUNCATE ON lock_target "
                 "EXECUTE FUNCTION on_clear()", "CREATE TRIGGER")
    wire.command("TRUNCATE lock_target", "TRUNCATE TABLE")
    available(peer, 9812, True)
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("TRUNCATE lock_target", "TRUNCATE TABLE", b"T")
    # A second session can block on this database's DDL lock before probing
    # the key. Inspect the owner's lock table inside the transaction instead.
    if review.server is None:
        wire.query("SELECT mode FROM pg_locks WHERE locktype = 'advisory' "
                   "AND pid = pg_backend_pid() AND objid = 9812 AND granted",
                   rows=[("ExclusiveLock",)], ready=b"T")
    else:
        messages = wire.send_statements("SELECT * FROM pg_locks")
        rows, error, _, _, _ = review.runner.decode_wire_result(messages)
        assert error is None and messages[-1] == (b"Z", b"T")
        assert [row for row in rows if row[0] == "advisory"] == [
            ["advisory", "info", "bigint:9812", "ExclusiveLock", "t"]], rows
    wire.command("COMMIT", "COMMIT")
    available(peer, 9812, True)


def cancel_waiter(review, owner):
    port = review.server["port"]
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        pid, secret = review.client.startup(sock, "alice", "info")
        waiter = Wire(review.client, sock)
        scalar(owner, "pg_advisory_lock(9762)")
        sock.sendall(waiter.packet(b"Q", b"SELECT pg_advisory_xact_lock(9762)\0"))
        # Observe the wait before cancelling. A fixed sleep can cancel an idle backend.
        deadline = time.monotonic() + 5
        while True:
            rows, error, _, _, _ = review.runner.decode_wire_result(
                owner.send_statements("SELECT * FROM pg_locks"))
            assert error is None
            waiting = [r for r in rows if r[0] == "advisory" and r[2] == "bigint:9762"]
            if sorted(r[4] for r in waiting) == ["f", "t"]:
                break
            assert time.monotonic() < deadline, rows
            time.sleep(0.01)
        review.client.send_cancel_request(port, pid, secret)
        waiter.check("cancel during lock wait", review.client.read_until_ready(sock),
                     state="57014", tag=None)
        scalar(owner, "pg_advisory_unlock(9762)", "t", 16)
        available(waiter, 9762, True)
        rows, error, _, _, _ = review.runner.decode_wire_result(
            owner.send_statements("SELECT * FROM pg_locks"))
        assert error is None and not any(r[0] == "advisory" for r in rows), rows


def recovery(review, wire):
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("INSERT INTO lock_target VALUES (2)", "INSERT 0 1", b"T")
    scalar(wire, "take_key(9811)", "t", 16, b"T")
    scalar(wire, "pg_advisory_xact_lock(9812)", ready=b"T")
    review.runner.restart_ours_after_crash(review.server, review.client)
    review.sock = review.server["sock"]
    fresh = Wire(review.client, review.sock)
    fresh.query("SELECT id FROM lock_target", tag="SELECT 0")
    for key in (9811, 9812):
        available(fresh, key, True)
    scalar(fresh, "take_key(9811)", "t", 16)
    scalar(fresh, "pg_advisory_unlock(9811)", "t", 16)


def main():
    review = Review("advisory_functions")
    try:
        with closing(connect_peer(review)) as sock:
            peer = Wire(review.client, sock)
            wire = Wire(review.client, review.sock)
            for mode in (wire, Wire(review.client, review.sock, extended=True)):
                signatures(mode, peer)
                unlock_warnings(mode)
                effects(mode, peer)
                overload_resolution(mode, peer)
                anonymous_blocks(mode, peer)
                boolean_effects(mode, peer)
            describe(wire, peer)
            routines(wire, peer)
            wait_limits(review, wire, peer)
            triggers(review, wire, peer)
        if review.server is not None:
            cancel_waiter(review, wire)
            recovery(review, wire)
        print("advisory function checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
