#!/usr/bin/env python3
"""Mix very wide rows with narrow rows at both ends of an ORDER BY slice."""
from compat.numeric_type_review import Review
from typed_sort_spill_protocol_e2e_test import binary


def main():
    review = Review("SORT_MIXED_WIDTH")
    try:
        review.query('CREATE TABLE mixed_sort(id integer, grp integer, payload text COLLATE "C")')
        rows = []
        for i in range(384):
            width = 49152 if i % 79 == 0 else (i * 31) % 129
            rows.append((i, None if i % 17 == 0 else i % 7, f"{i % 13:02}-" + "x" * width))
        for start in range(0, len(rows), 32):
            values = ",".join(f"({i},{g if g is not None else 'NULL'},'{s}')"
                              for i, g, s in rows[start:start + 32])
            review.query("INSERT INTO mixed_sort VALUES " + values)
        ordered = sorted(rows, key=lambda r: (r[1] is None, r[1], -r[0]))
        order = " ORDER BY grp ASC NULLS LAST,id DESC"
        query = "SELECT id,payload,ARRAY[id] AS ids FROM mixed_sort" + order
        expected = [[str(i), s, "{%d}" % i] for i, _, s in ordered]
        for budget in ("64kB", "16MB"):
            review.query(f"SET work_mem='{budget}'")
            for limit, offset in ((0, 0), (1, 0), (5, 2), (19, 365), (7, 390)):
                review.query(query + f" LIMIT {limit} OFFSET {offset}",
                             expected[offset:offset + limit], [23, 25, 1007])
            review.query(query, expected, [23, 25, 1007])
            binary(review, "SELECT id,payload FROM mixed_sort WHERE id >= $1" + order +
                   " LIMIT 19 OFFSET 2", [r[:2] for r in expected[2:21]])
            review.query("SELECT id,payload FROM mixed_sort UNION ALL "
                         "SELECT id,payload FROM mixed_sort WHERE id < 0 "
                         "ORDER BY payload,id LIMIT 5 OFFSET 2",
                         [[str(i), s] for i, _, s in sorted(rows, key=lambda r: (r[2], r[0]))[2:7]],
                         [23, 25])
        review.query("SET work_mem='64kB'")
        review.query("BEGIN")
        review.query("SAVEPOINT keep_rows")
        review.query("SELECT id,ARRAY[id] FROM mixed_sort ORDER BY 1/(id-381),id LIMIT 1",
                     state="22012")
        review.query("ROLLBACK TO keep_rows")
        review.query(query + " LIMIT 5", expected[:5], [23, 25, 1007])
        review.query("COMMIT")
        if review.server:
            review.query("BEGIN")
            review.query("INSERT INTO mixed_sort VALUES (999,0,'uncommitted')")
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            review.query("SET work_mem='64kB'")
            review.query(query, expected, [23, 25, 1007])
        review.query("DROP TABLE mixed_sort")
        review.complete(43 if review.server else 39)
    finally:
        review.close()


if __name__ == "__main__":
    main()
