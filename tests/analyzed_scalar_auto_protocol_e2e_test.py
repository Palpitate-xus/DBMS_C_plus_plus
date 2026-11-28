#!/usr/bin/env python3
"""Automatic ANALYZE samples committed writes, including MERGE."""
import importlib.util
import json
import os
from pathlib import Path
import struct


def integer_snapshot(path, population):
    data = path.read_bytes()
    magic = b"\0DBMS_ANALYZED_STATS\0"
    assert data.startswith(magic)
    position = len(magic)
    version, size = struct.unpack_from("<IQ", data, position)
    assert version == 1 and len(data) == position + 12 + size + 8
    checksum = 14695981039346656037
    for value in data[:-8]:
        checksum = ((checksum ^ value) * 1099511628211) & ((1 << 64) - 1)
    assert checksum == int.from_bytes(data[-8:], "little")
    position += 12
    generation, count = struct.unpack_from("<QI", data, position)
    assert count == 1, ("real automatic column statistics required", count)
    position += 12
    relation, attribute, inherited, physical, schema = struct.unpack_from(
        "<IhBQQ", data, position)
    assert relation > 0 and attribute == 1 and inherited == 0 and physical > 0
    position += 23
    actual, codec, width, modifier, kind, enum, binary, element, fields = struct.unpack_from(
        "<IIhiBBBBI", data, position)
    assert (actual, codec, width, modifier, kind, enum, element, fields) == (23, 23, 4, -1, 0, 0, 0, 0)
    position += 22
    collation, target, sample, nulls, total, fraction, average, distinct = struct.unpack_from(
        "<IiQQdfif", data, position)
    assert target == 100 and sample == population and total == population
    assert nulls == 0 and fraction == 0 and average == 4 and distinct == -1
    return generation


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "analyzed_scalar_auto_runner", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    snapshot = Path(server["dir"]) / "info/.analyzed_statistics"
    commands = 0
    evidence = Path(os.environ["DBMS_TEST_EVIDENCE_DIR"]) if os.environ.get("DBMS_TEST_EVIDENCE_DIR") else None
    trace = {"commands": [], "server_pid": server["process"].pid, "complete": False}

    def inspect(population, label):
        if evidence:
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / (label + ".bin")).write_bytes(snapshot.read_bytes())
        return integer_snapshot(snapshot, population)

    def query(sql, expected_tag=None):
        nonlocal commands
        commands += 1
        messages = client.simple_query(server["sock"], sql)
        rows, state, message, _, tag = runner.decode_wire_result(messages)
        trace["commands"].append({"sql": sql, "state": state, "message": message,
                                  "rows": rows, "tag": tag,
                                  "raw": [{"kind": k.decode(), "body_hex": b.hex()} for k, b in messages]})
        assert state is None, (sql, state, message)
        if sql.startswith("ANALYZE"):
            assert tag == "ANALYZE", (sql, tag)
        if expected_tag is not None:
            assert tag == expected_tag, (sql, tag)
        return rows

    def insert(first, last):
        query("INSERT INTO automatic_scalar VALUES " + ",".join(
            "(" + str(value) + ")" for value in range(first, last + 1)))

    def population(expected):
        actual = sorted(int(row[0]) for row in query("SELECT i FROM automatic_scalar"))
        assert actual == expected, (actual, expected)

    def planner_population(expected):
        document = json.loads("\n".join(row[0] for row in query(
            "EXPLAIN (FORMAT JSON) SELECT i FROM automatic_scalar")))
        assert document["totalRows"] == expected, document

    try:
        query("CREATE TABLE automatic_scalar(i integer)")
        insert(1, 55)
        generation = inspect(55, "after-automatic-insert55")
        assert generation == 1
        initial = snapshot.read_bytes()
        population(list(range(1, 56)))
        planner_population(55)

        query("BEGIN")
        insert(56, 110)
        assert snapshot.read_bytes() == initial, "uncommitted write published statistics"
        query("ROLLBACK")
        population(list(range(1, 56)))
        assert snapshot.read_bytes() == initial, "rollback published statistics"

        query("BEGIN")
        insert(56, 110)
        query("COMMIT")
        population(list(range(1, 111)))
        next_generation = inspect(110, "after-explicit-commit110")
        assert next_generation > generation
        generation = next_generation
        planner_population(110)

        query("UPDATE automatic_scalar SET i=i+1000 WHERE i>50")
        population(list(range(1, 51)) + list(range(1051, 1111)))
        next_generation = inspect(110, "after-automatic-update110")
        assert next_generation > generation
        generation = next_generation
        planner_population(110)

        query("DELETE FROM automatic_scalar WHERE i>=1000")
        population(list(range(1, 51)))
        next_generation = inspect(50, "after-automatic-delete50")
        assert next_generation > generation
        planner_population(50)

        before_merge = snapshot.read_bytes()
        update = ("MERGE INTO automatic_scalar AS t USING (VALUES (1)) AS s(k) ON t.i=s.k "
                  "WHEN MATCHED THEN UPDATE SET i=0")
        query(update, "MERGE 1")
        assert snapshot.read_bytes() == before_merge, "a single MERGE row forced statistics refresh"

        def merge_insert(first, last):
            values = ",".join(f"({value})" for value in range(first, last + 1))
            query(f"MERGE INTO automatic_scalar AS t USING (VALUES {values}) AS s(k) ON t.i=s.k "
                  "WHEN NOT MATCHED THEN INSERT (i) VALUES (s.k)", f"MERGE {last - first + 1}")

        query("BEGIN")
        merge_insert(51, 99)
        assert snapshot.read_bytes() == before_merge, "uncommitted MERGE published statistics"
        query("COMMIT")
        population([0] + list(range(2, 100)))
        generation = inspect(99, "after-committed-merge99")
        assert generation == next_generation + 1, "the threshold must trigger exactly one analysis"
        planner_population(99)

        before_rollback = snapshot.read_bytes()
        query("BEGIN")
        query("SAVEPOINT pending_merge")
        merge_insert(100, 149)
        assert snapshot.read_bytes() == before_rollback
        query("ROLLBACK TO SAVEPOINT pending_merge")
        query("COMMIT")
        assert snapshot.read_bytes() == before_rollback, "rolled-back MERGE published statistics"
        population([0] + list(range(2, 100)))

        query("MERGE INTO automatic_scalar AS t USING (VALUES (0)) AS s(k) ON t.i=s.k "
              "WHEN MATCHED THEN UPDATE SET i=-1", "MERGE 1")
        assert snapshot.read_bytes() == before_rollback, "rolled-back rows counted toward threshold"

        query("BEGIN")
        merge_insert(100, 148)
        query("PREPARE TRANSACTION 'auto_analyze_merge_commit'", "PREPARE TRANSACTION")
        assert snapshot.read_bytes() == before_rollback
        population([-1] + list(range(2, 100)))
        query("COMMIT PREPARED 'auto_analyze_merge_commit'", "COMMIT PREPARED")
        population([-1] + list(range(2, 149)))
        next_generation = inspect(148, "after-prepared-merge148")
        assert next_generation == generation + 1
        planner_population(148)

        prepared_commit = snapshot.read_bytes()
        query("BEGIN")
        merge_insert(149, 198)
        query("PREPARE TRANSACTION 'auto_analyze_merge_rollback'", "PREPARE TRANSACTION")
        query("ROLLBACK PREPARED 'auto_analyze_merge_rollback'", "ROLLBACK PREPARED")
        assert snapshot.read_bytes() == prepared_commit
        query("INSERT INTO automatic_scalar VALUES (149)", "INSERT 0 1")
        assert snapshot.read_bytes() == prepared_commit, "aborted prepared rows counted toward threshold"

        query("ALTER SYSTEM SET auto_analyze=off")
        assert query("SELECT pg_reload_conf()") == [["t"]]
        disabled = snapshot.read_bytes()
        insert(1001, 1055)
        population([-1] + list(range(2, 150)) + list(range(1001, 1056)))
        assert snapshot.read_bytes() == disabled, "disabled automatic analysis ran"
        query("ANALYZE automatic_scalar")
        assert inspect(204, "disabled-then-explicit204") > next_generation
        planner_population(204)
        trace["complete"] = True
        print("ANALYZED_SCALAR_AUTO_PROTOCOL commands=" + str(commands) +
              " committed_insert_update_delete_merge=1 rollback_unchanged=1 disabled_explicit=1")
    finally:
        runner.stop_ours(server)
        trace["server_exit"] = server["process"].returncode
        if evidence:
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / "trace-v1.json").write_text(json.dumps(trace, indent=2) + "\n")
        assert server["process"].returncode == 0, "ordinary server failed to shut down normally"


if __name__ == "__main__":
    main()
