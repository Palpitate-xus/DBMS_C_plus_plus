#!/usr/bin/env python3
"""A redirected counter must stop live transactions and preserve committed rows."""
from pathlib import Path

from session_setting_functions_protocol_e2e_test import Wire, runner


def check_redirect(name):
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        w = Wire(client, server["sock"])
        w.command("CREATE TABLE t(k integer PRIMARY KEY, n integer)", "CREATE TABLE")
        w.command("INSERT INTO t VALUES (42,1)", "INSERT 0 1")
        path = Path(server["dir"]) / name
        saved = path.with_name(name + ".saved")
        original = path.read_bytes()
        path.rename(saved)
        path.symlink_to(saved.name)
        w.query("SELECT n FROM t WHERE k=42", state="58030", tag=None)
        w.query("INSERT INTO t VALUES (43,2)", state="58030", tag=None)

        def restore():
            assert path.is_symlink() and saved.read_bytes() == original
            saved.replace(path)

        runner.restart_ours_after_crash(server, client, before_restart=restore)
        w = Wire(client, server["sock"])
        w.query("SELECT k,n FROM t ORDER BY k", rows=[("42", "1")])
        w.command("INSERT INTO t VALUES (44,3)", "INSERT 0 1")
        runner.restart_ours_after_crash(server, client)
        w = Wire(client, server["sock"])
        w.query("SELECT k,n FROM t ORDER BY k", tag="SELECT 2",
                rows=[("42", "1"), ("44", "3")])
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    check_redirect(".txnid")
    check_redirect(".txnid.lock")
