#!/usr/bin/env python3
"""Rebuild one named index without replacing its siblings."""

from functools import partial
from hashlib import sha256
from pathlib import Path
import socket

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire
from unique_update_batch_protocol_e2e_test import check_query, check_reply


ROW_SQL = "SELECT id,qty,note FROM rx_one ORDER BY id"
ROWS = [("1", "10", None), ("2", "20", ""), ("3", "20", "NULL"), ("4", "30", "text")]
FILES = {
    "rx_one_pkey": "rx_one.idx",
    "Wanted": "rx_one_qty.idx",
    "rx_hash": "rx_one_note.hidx",
    "rx_combo": "rx_one.idx_rx_combo",
    "rx_brin": "rx_one_qty.brin",
    "shadow_wanted": "rx_other__target_qty.idx",
}


def fixture(query):
    query("CREATE TABLE rx_one(id int PRIMARY KEY, qty int, note text)", "CREATE TABLE")
    query("INSERT INTO rx_one VALUES (1,10,NULL),(2,20,''),(3,20,'NULL'),(4,30,'text')",
          "INSERT 0 4")
    query('CREATE INDEX "Wanted" ON rx_one(qty)', "CREATE INDEX")
    query("CREATE INDEX rx_hash ON rx_one USING hash(note)", "CREATE INDEX")
    query("CREATE INDEX rx_combo ON rx_one(qty,id)", "CREATE INDEX")
    query("CREATE INDEX rx_brin ON rx_one USING brin(qty) WITH (pages_per_range=2)", "CREATE INDEX")
    query("CREATE SCHEMA rx_other", "CREATE SCHEMA")
    query("CREATE TABLE rx_other.target(id int PRIMARY KEY, qty int)", "CREATE TABLE")
    query("INSERT INTO rx_other.target VALUES (1,111)", "INSERT 0 1")
    query('CREATE INDEX "Wanted" ON rx_other.target(qty)', "CREATE INDEX")


def check_rebuilds(query, generation):
    query("REINDEX INDEX rx_missing", state="42P01")
    query("REINDEX INDEX rx_one", state="42809")
    query("REINDEX INDEX rx_absent_schema.ix", state="3F000")
    query('SET search_path TO rx_other, public', "SET")
    before = generation()
    query('REINDEX INDEX "Wanted"', "REINDEX")
    after = generation()
    assert [key for key in before if before[key] != after[key]] == ["shadow_wanted"]
    query("SET search_path TO public", "SET")

    for name in FILES:
        if name == "shadow_wanted":
            continue
        before = generation()
        query(f'REINDEX INDEX public."{name}"', "REINDEX")
        after = generation()
        assert [key for key in before if before[key] != after[key]] == [name], (name, before, after)
        query(ROW_SQL, "SELECT 4", ROWS)
        query("SELECT id,qty,note FROM rx_one WHERE qty=20 ORDER BY id",
              "SELECT 2", ROWS[1:3])

    query("BEGIN", "BEGIN", ready=b"T")
    query("SAVEPOINT before_rebuild", "SAVEPOINT", ready=b"T")
    query("UPDATE rx_one SET qty=12 WHERE id=1", "UPDATE 1", ready=b"T")
    query('REINDEX INDEX "Wanted"', "REINDEX", ready=b"T")
    query(ROW_SQL, "SELECT 4", [("1", "12", None), *ROWS[1:]], ready=b"T")
    query("ROLLBACK TO before_rebuild", "ROLLBACK", ready=b"T")
    query(ROW_SQL, "SELECT 4", ROWS, ready=b"T")
    query("COMMIT", "COMMIT")
    query("SELECT id,qty,note FROM rx_one WHERE qty=10", "SELECT 1", ROWS[:1])


def check_writer_conflict(query, peer):
    query("BEGIN", "BEGIN", ready=b"T")
    query("INSERT INTO rx_one VALUES(5,50,'pending')", "INSERT 0 1", ready=b"T")
    peer("SET lock_timeout = '150ms'", "SET")
    peer('REINDEX INDEX "Wanted"', state="55P03")
    query("ROLLBACK", "ROLLBACK")
    peer('REINDEX INDEX "Wanted"', "REINDEX")
    peer(ROW_SQL, "SELECT 4", ROWS)


def check_transactional_fallback(query, client, sock, root):
    wanted = root / FILES["Wanted"]
    original = wanted.read_bytes()
    sql = 'REINDEX INDEX "Wanted"; REINDEX INDEX rx_missing'
    frames = client.simple_query(sock, sql)
    assert (b"C", b"REINDEX\x00") in frames
    errors = [client.diagnostic_fields(body).get(b"C") for kind, body in frames if kind == b"E"]
    assert errors == [b"42P01"] and frames[-1] == (b"Z", b"I"), frames
    assert wanted.read_bytes() == original
    query(ROW_SQL, "SELECT 4", ROWS)

    query("CREATE TABLE rx_filtered(id int PRIMARY KEY, qty int, note text)", "CREATE TABLE")
    query("INSERT INTO rx_filtered VALUES(1,0,'low'),(2,20,'high')", "INSERT 0 2")
    query("CREATE INDEX rx_partial ON rx_filtered(qty) WHERE qty>=10", "CREATE INDEX")
    query("CREATE INDEX rx_expression ON rx_filtered((upper(note)))", "CREATE INDEX")
    query("REINDEX INDEX rx_partial", "REINDEX")
    query("REINDEX INDEX rx_expression", "REINDEX")
    query("SELECT id,qty,note FROM rx_filtered WHERE qty>=10",
          "SELECT 1", [("2", "20", "high")])


def file_generations(root, files):
    result = {}
    for key, filename in files.items():
        path = root / filename
        result[key] = (path.stat().st_ino, sha256(path.read_bytes()).hexdigest())
    return result


def check_auxiliary(query, root):
    definitions = [
        ("rx_bloom", "bloom", "txt", "rx_extra_txt.bidx"),
        ("rx_fts", "fulltext", "txt", "rx_extra_txt.fti"),
        ("rx_gin", "gin", "arr", "rx_extra_arr.gin"),
        ("rx_gist", "gist", "txt", "rx_extra_txt.gist"),
        ("rx_spgist", "spgist", "loc", "rx_extra_loc.spgist"),
    ]
    query("CREATE TABLE rx_extra(id int PRIMARY KEY, txt text, arr integer[], loc point)",
          "CREATE TABLE")
    query("""INSERT INTO rx_extra VALUES
          (1,'original one','{1,2}','(1,2)'),(2,'other','{2,3}','(3,4)'),(3,NULL,NULL,NULL)""",
          "INSERT 0 3")
    files = {"primary": "rx_extra.idx"}
    for name, method, key, filename in definitions:
        query(f"CREATE INDEX {name} ON rx_extra USING {method}({key})", "CREATE INDEX")
        files[name] = filename
    sql = "SELECT id,txt,arr,loc FROM rx_extra ORDER BY id"
    rows = [("1", "original one", "{1,2}", "(1,2)"),
            ("2", "other", "{2,3}", "(3,4)"), ("3", None, None, None)]
    for name, _, _, _ in definitions:
        before = file_generations(root, files)
        query(f"REINDEX INDEX {name}", "REINDEX")
        after = file_generations(root, files)
        assert [k for k in before if before[k] != after[k]] == [name], (name, before, after)
        query(sql, "SELECT 3", rows)

    # A single rebuild does not make sibling indexes safe to use after a
    # pending data change. Keep the table's existing recovery marker.
    marker = root / "rx_extra.specialized_index_dirty"
    query("BEGIN", "BEGIN", ready=b"T")
    query("UPDATE rx_extra SET txt='not committed' WHERE id=1", "UPDATE 1", ready=b"T")
    pending = marker.read_bytes()
    assert pending
    query("REINDEX INDEX rx_gin", "REINDEX", ready=b"T")
    assert marker.read_bytes() == pending
    query("ROLLBACK", "ROLLBACK")
    query(sql, "SELECT 3", rows)


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    root = Path(server["dir"]) / "info"
    try:
        query = partial(check_query, client, runner, server["sock"])

        generation = partial(file_generations, root, FILES)
        fixture(query)
        check_rebuilds(query, generation)
        before = generation()
        sql = "REINDEX INDEX rx_combo"
        frames = Wire(client, server["sock"], extended=True).send_statements(sql)
        check_reply(runner, sql, frames, "REINDEX")
        after = generation()
        assert [key for key in before if before[key] != after[key]] == ["rx_combo"]
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=15) as other:
            client.startup(other, "alice", "info")
            check_writer_conflict(query, partial(check_query, client, runner, other))
        check_transactional_fallback(query, client, server["sock"], root)

        # The definition is still visible when a recoverable index file is
        # missing. REINDEX must not substitute a full-table rebuild.
        expected = generation()
        (root / FILES["rx_brin"]).unlink()
        query("REINDEX INDEX rx_brin", "REINDEX")
        after = generation()
        assert {k: v for k, v in after.items() if k != "rx_brin"} == {
            k: v for k, v in expected.items() if k != "rx_brin"}
        physical = (root / FILES["rx_brin"]).read_bytes()
        assert physical
        assert not (root / ".rx_one.reindex_swap").exists()
        runner.restart_ours_after_crash(server, client)
        query = partial(check_query, client, runner, server["sock"])
        query(ROW_SQL, "SELECT 4", ROWS)
        query("SELECT id,qty,note FROM rx_one WHERE qty=20 ORDER BY id", "SELECT 2", ROWS[1:3])
        assert sha256((root / FILES["rx_brin"]).read_bytes()).digest() == sha256(physical).digest()
        check_auxiliary(query, root)
        print("[REINDEX INDEX] named selection, sibling files, savepoint, lock and recovery passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
