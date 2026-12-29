#!/usr/bin/env python3
"""Planner GUCs must not leak across connections, savepoints or reloads."""
from contextlib import ExitStack
import socket

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def check(wire, name, value, ready=b"I"):
    wire.show(name, value, ready)
    wire.setting(name, value, ready)
    wire.query(f"SELECT setting FROM pg_settings WHERE name='{name}'",
               rows=[(value,)], ready=ready, fields=[("setting", 25)])


def check_session(a, b):
    for name, default, custom in (
            ("seq_page_cost", "1", "9"), ("random_page_cost", "4", "2.25"),
            ("cpu_tuple_cost", "0.01", "0.05"), ("cpu_index_tuple_cost", "0.005", "0.07"),
            ("cpu_operator_cost", "0.0025", "0.1"), ("enable_nestloop", "on", "off"),
            ("enable_hashjoin", "on", "off"), ("enable_mergejoin", "on", "off")):
        check(a, name, default)
        a.command(f"SET {name} TO {custom}", "SET")
        check(a, name, custom)
        check(b, name, default)
        a.command("RESET " + name, "RESET")
        check(a, name, default)

    a.command("SET seq_page_cost=11", "SET")
    a.command("BEGIN", "BEGIN", b"T")
    a.command("SET LOCAL seq_page_cost=6", "SET", b"T")
    a.command("SET random_page_cost=3", "SET", b"T")
    a.command("SAVEPOINT marker", "SAVEPOINT", b"T")
    a.command("SET seq_page_cost FROM CURRENT", "SET", b"T")
    a.command("SET LOCAL enable_hashjoin = off", "SET", b"T")
    check(a, "enable_hashjoin", "off", b"T")
    check(b, "enable_hashjoin", "on")
    a.command("ROLLBACK TO marker", "ROLLBACK", b"T")
    check(a, "enable_hashjoin", "on", b"T")
    check(a, "seq_page_cost", "6", b"T")
    a.command("RELEASE marker", "RELEASE", b"T")
    a.command("COMMIT", "COMMIT")
    check(a, "seq_page_cost", "11")
    check(a, "random_page_cost", "3")
    check(b, "seq_page_cost", "1")
    check(b, "random_page_cost", "4")

    a.command("BEGIN", "BEGIN", b"T")
    a.command("RESET ALL", "RESET", b"T")
    check(a, "seq_page_cost", "1", b"T")
    a.command("ROLLBACK", "ROLLBACK")
    check(a, "seq_page_cost", "11")
    a.command("RESET ALL", "RESET")
    check(a, "seq_page_cost", "1")
    check(a, "random_page_cost", "4")

    a.value("set_config('enable_mergejoin','NO',false)", "off")
    check(a, "enable_mergejoin", "off")
    check(b, "enable_mergejoin", "on")
    a.value("set_config('enable_mergejoin',NULL,false)", "on")
    a.value("set_config('seq_page_cost','1.234567892',false)", "1.23457")
    a.query("SET seq_page_cost=-2", tag=None, state="22023")
    a.query("SET seq_page_cost='NaN'", tag=None, state="22023")
    a.query("SET enable_hashjoin='o'", tag=None, state="22023")
    check(a, "seq_page_cost", "1.23457")
    a.command("RESET seq_page_cost", "RESET")


def main():
    review = Review("PLANNER_SETTINGS")
    try:
        with ExitStack() as stack:
            def connect(options=None):
                if review.server:
                    host, port = "127.0.0.1", review.server["port"]
                    user, database, password = "alice", "info", "secret"
                else:
                    host, port, user, database, password = review.runner._reference_connection_settings()
                sock = stack.enter_context(socket.create_connection(
                    (host, port), review.runner.wire_timeout()))
                review.client.startup(sock, user, database, password=password,
                                      validate_dbms_status=bool(review.server),
                                      startup_parameters=options)
                return sock

            peer = connect()
            for extended in (False, True):
                a = Wire(review.client, review.sock, extended)
                b = Wire(review.client, peer, not extended)
                check_session(a, b)
            startup = Wire(review.client, connect({"options": "-c seq_page_cost=5 -c enable_mergejoin=off"}))
            check(startup, "seq_page_cost", "5")
            check(startup, "enable_mergejoin", "off")
            startup.command("SET seq_page_cost=8", "SET")
            startup.command("RESET seq_page_cost", "RESET")
            check(startup, "seq_page_cost", "5")
            check(a, "seq_page_cost", "1")
            if review.server:
                a.command("SET seq_page_cost=3", "SET")
                a.command("ALTER SYSTEM SET seq_page_cost=7", "ALTER SYSTEM")
                a.query("SELECT pg_reload_conf()", rows=[("t",)])
                check(a, "seq_page_cost", "3")
                check(b, "seq_page_cost", "7")
                check(startup, "seq_page_cost", "5")
                a.command("RESET seq_page_cost", "RESET")
                check(a, "seq_page_cost", "7")
    finally:
        review.close()
    print("[PLANNER SETTINGS] session, transaction and startup checks passed")


if __name__ == "__main__":
    main()
