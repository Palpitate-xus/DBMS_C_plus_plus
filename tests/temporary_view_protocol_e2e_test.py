#!/usr/bin/env python3
"""Temporary view names, visibility, rollback, session cleanup and recovery."""
from contextlib import closing

from advisory_function_protocol_e2e_test import connect_peer
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def exercise(review, extended):
    w = Wire(review.client, review.sock, extended)
    w.command("CREATE VIEW tv_scope AS SELECT 20 AS n", "CREATE VIEW")
    with closing(connect_peer(review)) as sock:
        peer = Wire(review.client, sock, extended)
        peer.command("CREATE TEMPORARY VIEW tv_scope AS SELECT 30 AS n", "CREATE VIEW")
        peer.query("SELECT n FROM tv_scope", rows=[("30",)])
        peer.query("SELECT n FROM pg_temp.tv_scope", rows=[("30",)])
        peer.query("SELECT n FROM public.tv_scope", rows=[("20",)])
        w.query("SELECT n FROM tv_scope", rows=[("20",)])
        w.command("CREATE TEMP VIEW tv_scope AS SELECT 40 AS n", "CREATE VIEW")
        w.query("SELECT n FROM tv_scope", rows=[("40",)])
        w.query("CREATE TEMP SEQUENCE tv_scope", state="42P07", tag=None)
        w.command("DROP VIEW pg_temp.tv_scope", "DROP VIEW")
        w.query("SELECT n FROM tv_scope", rows=[("20",)])
        w.command("CREATE TEMP SEQUENCE tv_scope", "CREATE SEQUENCE")
        w.query("CREATE TEMP VIEW tv_scope AS SELECT 50 AS n", state="42P07", tag=None)
        w.command("DROP SEQUENCE tv_scope", "DROP SEQUENCE")
        peer.command("CREATE OR REPLACE TEMP VIEW tv_scope AS SELECT 31 AS n", "CREATE VIEW")
        peer.query("SELECT n FROM tv_scope", rows=[("31",)])
        peer.command("DISCARD TEMP", "DISCARD TEMP")
        peer.query("SELECT n FROM tv_scope", rows=[("20",)])
        peer.command("CREATE TEMP VIEW tv_other AS SELECT 71 AS n", "CREATE VIEW")
        w.query("SELECT n FROM tv_other", state="42P01", tag=None)
    w.command("BEGIN", "BEGIN", b"T")
    w.command("CREATE VIEW pg_temp.tv_scope AS SELECT 60 AS n", "CREATE VIEW", b"T")
    w.query("SELECT n FROM tv_scope", rows=[("60",)], ready=b"T")
    w.command("ROLLBACK", "ROLLBACK")
    w.query("SELECT n FROM tv_scope", rows=[("20",)])
    w.command("DROP VIEW tv_scope", "DROP VIEW")


def main():
    review = Review("temporary_views")
    try:
        for extended in (False, True):
            exercise(review, extended)
        if review.server:
            w = Wire(review.client, review.sock)
            w.command("CREATE TEMP VIEW tv_restart AS SELECT 1 AS n", "CREATE VIEW")
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            w = Wire(review.client, review.sock)
            w.query("SELECT n FROM tv_restart", state="42P01", tag=None)
            w.command("CREATE TEMP SEQUENCE tv_restart", "CREATE SEQUENCE")
        print("Temporary view checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
