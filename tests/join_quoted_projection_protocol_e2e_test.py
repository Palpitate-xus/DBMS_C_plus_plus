#!/usr/bin/env python3
"""Quoted JOIN column references must retain actual values, not become NULL."""

import importlib.util
from pathlib import Path

from session_setting_functions_protocol_e2e_test import Wire


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "join_quoted_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        return runner.decode_wire_result(
            client.simple_query(server["sock"], sql), include_types=True)

    try:
        for sql in (
                'CREATE TABLE quoted_join_a (id INT, "MixedText" TEXT);',
                'CREATE TABLE quoted_join_b (id INT, "MixedText" TEXT);',
                "INSERT INTO quoted_join_a VALUES(1, 'a b'), (2, NULL);",
                "INSERT INTO quoted_join_b VALUES(1, 'NULL'), (3, 'right only');"):
            assert query(sql)[1] is None, sql
        join = ' FROM quoted_join_a l LEFT JOIN quoted_join_b r ON l.id=r.id'
        wire = Wire(client, server["sock"])
        sql = 'SELECT ARRAY[l.id,r.id] AS ids' + join + ' WHERE false'
        frames = wire.exchange(wire.parse(sql) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
        assert [k for k, _ in frames] == [b"1", b"t", b"T", b"Z"], frames
        assert client.row_description_fields(frames) == [(b"ids", 0, 0, 1007, -1, -1, 0)], frames
        for element, state in (('id', '42702'), ('l.missing', '42703'), ('z.id', '42P01')):
            sql = 'SELECT ARRAY[l.id,' + element + ']' + join
            assert query(sql)[1] == state, sql
        cases = (
            ('SELECT ARRAY[l.id,r.id] AS ids' + join + ' ORDER BY l.id',
             [["{1,1}"], ["{2,NULL}"]], ["ids"], [1007]),
            ('SELECT l."id", r."id" FROM quoted_join_a l '
             'JOIN quoted_join_b r ON l.id=r.id;',
             [["1", "1"]], ["id", "id"], [23, 23]),
            ('SELECT "l"."id", "l"."MixedText" AS a, "r"."MixedText" AS b '
             'FROM quoted_join_a "l" LEFT JOIN quoted_join_b "r" '
             'ON "l"."id"="r"."id" ORDER BY "l"."id";',
             [["1", "a b", "NULL"], ["2", None, None]],
             ["id", "a", "b"], [23, 25, 25]),
            ('SELECT l."MixedText", r."MixedText" FROM quoted_join_a l '
             'FULL JOIN quoted_join_b r ON l.id=r.id ORDER BY l.id NULLS LAST, r.id;',
             [["a b", "NULL"], [None, None], [None, "right only"]],
             ["MixedText", "MixedText"], [25, 25]),
        )
        for sql, rows, names, types in cases:
            actual = query(sql)
            assert actual[1] is None, (sql, actual)
            assert actual[0] == rows and actual[3] == names and actual[5] == types, (sql, actual)
            assert actual[4] == f"SELECT {len(rows)}", (sql, actual)
        print("[JOIN QUOTED PROJECTION PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
