#!/usr/bin/env python3
"""Index readers report corruption; independent heap readers stay exact."""

import importlib.util
from pathlib import Path
import struct


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "index_corruption_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def expect(sql, expected_state=None):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state == expected_state, (sql, rows, state, message)
        return rows

    def corrupt(path):
        assert path.is_file(), path
        pages = bytearray(4096 * 3)
        struct.pack_into("=IIH", pages, 0, 1, 3, 2)
        struct.pack_into("=I", pages, 4096 + 3, 2)
        struct.pack_into("=I", pages, 8192 + 3, 1)
        replacement = path.with_name(path.name + ".corrupt-test")
        replacement.write_bytes(pages)
        replacement.replace(path)

    try:
        expect("CREATE TABLE corrupt_items (id INT PRIMARY KEY, tenant INT, state INT);")
        expect("CREATE INDEX corrupt_tenant_idx ON corrupt_items(tenant);")
        expect("CREATE INDEX corrupt_state_idx ON corrupt_items(state);")
        expect("INSERT INTO corrupt_items VALUES (1,7,8);")
        expect("CREATE TABLE corrupt_demand (seq INT PRIMARY KEY, wanted INT);")
        expect("INSERT INTO corrupt_demand VALUES (1,1),(2,99),(3,NULL);")
        correlated = ("SELECT (SELECT i.state FROM corrupt_items i WHERE i.id=o.wanted) "
                      "FROM corrupt_demand o WHERE o.seq={};")
        for seq, value in ((1, "8"), (2, None), (3, None)):
            assert expect(correlated.format(seq)) == [[value]]
        queries = (
            "SELECT id FROM corrupt_items WHERE id=1;",
            "SELECT id FROM corrupt_items WHERE state=8;",
            "SELECT id FROM corrupt_items WHERE tenant=7 AND state=8;",
            "SELECT count(*) FROM corrupt_items WHERE state=8;",
        )
        for sql in queries:
            assert expect(sql) == [["1"]]
        other_queries = (
            ("SELECT tenant,count(*) FROM corrupt_items WHERE state=8 GROUP BY tenant;",
             [["7", "1"]]),
            ("SELECT tenant,count(*) FROM corrupt_items WHERE state=8 "
             "GROUP BY tenant HAVING count(*)>0;", [["7", "1"]]),
            ("SELECT EXISTS(SELECT 1 FROM corrupt_items WHERE state=8);", [["t"]]),
        )
        for sql, rows in other_queries:
            assert expect(sql) == rows
        index_queries = queries[:3] + (other_queries[1][0],)
        for sql in index_queries:
            plan = expect("EXPLAIN ANALYZE " + sql)
            assert any(node in str(plan) for node in ("IndexScan", "BitmapHeapScan")), (sql, plan)
        heap_queries = ((queries[3], [["1"]]),
                        ("SELECT count(*) FROM corrupt_items WHERE state=99;", [["0"]]),
                        other_queries[0],
                        ("SELECT id FROM corrupt_items WHERE state IN (8,9) ORDER BY id LIMIT 1;", [["1"]]),
                        other_queries[-1],
                        ("SELECT EXISTS(SELECT 1 FROM corrupt_items WHERE state=99);", [["f"]]))
        for sql, _ in heap_queries[:4]:
            plan = expect("EXPLAIN ANALYZE " + sql)
            # A heap filter may append page counters after the relation name.
            assert any(line.strip().startswith(("TableScan(table=corrupt_items)",
                                                "TableScan(table=corrupt_items, "))
                       for line, in plan), (sql, plan)
            assert "usedSecondaryKeys=false" in str(plan), (sql, plan)
            assert not any(node in str(plan) for node in ("IndexScan", "BitmapHeapScan")), (sql, plan)
        for sql, rows in heap_queries:
            assert expect(sql) == rows

        # One page is cheaper to scan. Repeat the same shapes on a larger
        # table so the secondary index is actually opened before corruption.
        expect("CREATE TABLE many_items (id INT, tenant INT, state INT, pad TEXT);")
        expect("INSERT INTO many_items SELECT i,7,i,repeat('x',512) FROM generate_series(1,256) g(i);")
        expect("CREATE INDEX many_state_idx ON many_items(state);")
        batch_queries = (
            ("SELECT tenant,count(*) FROM many_items WHERE state=8 GROUP BY tenant;", [["7", "1"]]),
            ("SELECT count(*) FROM many_items WHERE state=8;", [["1"]]),
            ("SELECT id FROM many_items WHERE state IN (8,9) ORDER BY id LIMIT 1;", [["8"]]),
            ("SELECT id FROM many_items WHERE state<=9 ORDER BY state DESC,id LIMIT 1;", [["9"]]),
        )
        for sql, rows in batch_queries:
            assert expect(sql) == rows
            plan = expect("EXPLAIN ANALYZE " + sql)
            assert "usedSecondaryKeys=true" in str(plan), (sql, plan)
            if "ORDER BY state" in sql:
                assert "signedIndexRange=true" in str(plan), (sql, plan)
                assert "pageDemand=1" in str(plan) and "lookupKeys=1," in str(plan), (sql, plan)
        database = Path(server["dir"]) / "info"
        # A damaged root prevents opening the optional index. A damaged
        # leaf encountered after a successful open must fail the query.
        expect("CHECKPOINT;")
        index = database / "many_items_state.idx"
        pages = bytearray(index.read_bytes())
        root_page, _, _, key_format = struct.unpack_from("=IIHH", pages)
        assert key_format == 0xC55A and 0 < root_page < len(pages) // 4096

        def damage_page(page):
            data = pages.copy()
            data[page * 4096 + 32] ^= 1
            damaged = index.with_suffix(".bad-checksum")
            damaged.write_bytes(data)
            damaged.replace(index)

        damage_page(root_page)
        for sql, rows in batch_queries:
            assert expect(sql) == rows
            assert "usedSecondaryKeys=false" in str(expect("EXPLAIN ANALYZE " + sql))
        is_leaf, nkeys = struct.unpack_from("=BH", pages, root_page * 4096)
        assert not is_leaf and nkeys > 0
        first_child, = struct.unpack_from("=I", pages, root_page * 4096 + 3 + 20 * nkeys)
        assert pages[first_child * 4096] == 1
        damage_page(first_child)
        for sql, _ in batch_queries:
            assert expect(sql, "XX001") == []
        assert expect("SELECT count(*) FROM many_items;") == [["256"]]

        corrupt(database / "corrupt_items.idx")
        corrupt(database / "corrupt_items_tenant.idx")
        corrupt(database / "corrupt_items_state.idx")
        corrupt(database / "many_items_state.idx")
        for sql, _ in batch_queries:
            assert expect(sql, "XX001") == []
        for sql in index_queries:
            assert expect(sql, "XX001") == []
        for seq in (1, 2):
            assert expect(correlated.format(seq), "XX001") == []
        assert expect(correlated.format(3)) == [[None]]
        # A heap scan must not open a damaged index, even when the
        # planner considered using it. Check both hits and misses.
        for sql, rows in heap_queries:
            assert expect(sql) == rows
        assert expect("SELECT id FROM corrupt_items;") == [["1"]]
        assert expect("SELECT 42;") == [["42"]]
        print("INDEX_READER_ROUTE_COMPLETE 8 INDEX_ERRORS 6 EXACT_HEAP_CONTROLS")
        print("[INDEX CORRUPTION PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
