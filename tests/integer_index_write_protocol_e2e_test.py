#!/usr/bin/env python3
"""Integer index writes preserve key identity, access paths and durable results."""

from contextlib import contextmanager
import fcntl
import importlib.util
import json
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import time


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "integer_write_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def reply(frames, sql, expected_state=None, tag=None, ready=None, returning=False):
        rows, state, message, names, actual_tag, types = runner.decode_wire_result(frames, True)
        assert state == expected_state, (sql, state, message, rows)
        if tag is not None:
            assert actual_tag == tag, (sql, actual_tag, tag)
        if ready is not None:
            assert frames[-1] == (b"Z", ready), (sql, frames[-1], ready)
        if returning:
            assert names == ["id", "v"] and types == [23, 23], (sql, names, types)
            assert [kind for kind, _ in frames] == [b"T", *([b"D"] * len(rows)), b"C", b"Z"], sql
        return rows

    def query(sql, expected_state=None, *, tag=None, ready=None, returning=False, connection=None):
        frames = client.simple_query(connection or server["sock"], sql)
        return reply(frames, sql, expected_state, tag, ready, returning)

    def analyzed(select):
        document = json.loads("\n".join(row[0] for row in query(
            "EXPLAIN (FORMAT JSON,ANALYZE TRUE,TIMING FALSE) " + select)))
        assert document["actualRows"] == 1, (select, document)

    def restart_after_crash():
        server["process"].kill()
        assert server["process"].wait(timeout=20) == -signal.SIGKILL
        server["sock"].close()
        server["sock"] = None
        server["process"] = subprocess.Popen(
            [runner.DBMS_MAIN, "--data-dir", server["dir"], "--server", str(server["port"]), "--insecure"],
            cwd=server["dir"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 20
        while True:
            try:
                runner.reconnect_ours(server, client)
                return
            except ConnectionRefusedError:
                assert server["process"].poll() is None and time.monotonic() < deadline
                time.sleep(0.05)

    def check_point_writes():
        table = "integer_point_write"
        table_key = "integer_point_table_key"
        pair = "integer_point_pair"
        source = "integer_point_join_source"
        empty_source = "integer_point_join_empty"
        placement = "integer_update_placement"
        insert_placement = "integer_insert_placement"
        count = 64
        padding = "x" * 504
        point_keys = {-1, *range(1, 7)}
        keys = (-1, *range(1, count + 1))
        values = ",".join(f"({i},{3 * i},'{'s' if i in point_keys else padding}')" for i in keys)
        query(f"CREATE TABLE {table}(id INT PRIMARY KEY,v INT NOT NULL,pad VARCHAR(504))", tag="CREATE TABLE")
        query(f"CREATE TABLE {table_key}(id INT,v INT NOT NULL,pad VARCHAR(504),PRIMARY KEY(id))", tag="CREATE TABLE")
        query(f"CREATE TABLE {pair}(id INT,v INT,pad VARCHAR(504),PRIMARY KEY(id,v))", tag="CREATE TABLE")
        query(f"INSERT INTO {table} VALUES {values}", tag=f"INSERT 0 {len(keys)}")
        query(f"INSERT INTO {table_key} VALUES {values}", tag=f"INSERT 0 {len(keys)}")
        query(f"INSERT INTO {pair} VALUES {values},(1,9999,'{padding}')", tag=f"INSERT 0 {len(keys) + 1}")
        query(f"CREATE TABLE {source}(id INT PRIMARY KEY,n INT)", tag="CREATE TABLE")
        query(f"CREATE TABLE {empty_source}(id INT PRIMARY KEY,n INT)", tag="CREATE TABLE")
        query(f"INSERT INTO {source} VALUES(3,324),(4,12),(5,15),(6,18)", tag="INSERT 0 4")
        query("CREATE SEQUENCE integer_point_join_calls", tag="CREATE SEQUENCE")
        query("CREATE SEQUENCE integer_point_empty_calls", tag="CREATE SEQUENCE")
        query("CREATE SEQUENCE compound_join_set_calls", tag="CREATE SEQUENCE")
        query(f"CREATE TABLE {placement}(id INT PRIMARY KEY,v INT NOT NULL,pad VARCHAR(504))", tag="CREATE TABLE")
        wide_values = ",".join(f"({i},{3 * i},'{padding}')" for i in range(1, 46))
        query(f"INSERT INTO {placement} VALUES {wide_values}", tag="INSERT 0 45")
        query(f"INSERT INTO {placement} VALUES(101,303,'s'),(102,306,'t')", tag="INSERT 0 2")
        query(f"CREATE TABLE {insert_placement}(id INT PRIMARY KEY,v INT NOT NULL,pad VARCHAR(504))",
              tag="CREATE TABLE")
        query(f"CREATE INDEX {insert_placement}_value ON {insert_placement}(v)", tag="CREATE INDEX")
        insert_values = ",".join(f"({i},{3 * i},'{padding[:490]}')" for i in range(1, 45))
        query(f"INSERT INTO {insert_placement} VALUES {insert_values}", tag="INSERT 0 44")
        query("CHECKPOINT", tag="CHECKPOINT")
        database = Path(server["dir"], "info")
        page_size = 8192
        slot_size = 4
        protected_pages = {}

        def heap_page(page):
            sizes = {}
            lower, upper = struct.unpack_from("<HH", page, 12)
            assert 24 <= lower <= upper <= page_size
            for item in range(24, lower, slot_size):
                offset, length_and_flags = struct.unpack_from("<HH", page, item)
                if length_and_flags >> 14 == 1:
                    offset &= 0x7fff
                    header_bytes = page[offset + 22]
                    key = struct.unpack_from("<i", page, offset + header_bytes)[0]
                    sizes[key] = length_and_flags & 0x3fff
            return upper - lower, sizes

        for name in (table, table_key, pair):
            image = (database / f"{name}.dt").read_bytes()
            magic, page_count = struct.unpack_from("<II", image)
            assert magic == 0x44415441 and len(image) == page_count * page_size and page_count > 2
            pages = {page: heap_page(image[page * page_size:(page + 1) * page_size])
                     for page in range(1, page_count)}
            first_free, first_sizes = pages[1]
            assert point_keys <= first_sizes.keys(), (name, first_sizes)
            replacement_space = max(first_sizes[key] + slot_size for key in point_keys)
            # Locate the row and place its new version with the earlier page available.
            assert first_free >= 3 * replacement_space, (name, first_free, replacement_space)
            full_unrelated = [page for page, (free, sizes) in pages.items()
                              if page > 1 and free < replacement_space and sizes.keys().isdisjoint(point_keys)]
            assert full_unrelated, (name, pages)
            protected_pages[name] = max(full_unrelated)

        image = (database / f"{placement}.dt").read_bytes()
        assert struct.unpack_from("<II", image) == (0x44415441, 5) and len(image) == 5 * page_size
        placement_pages = [heap_page(image[page * page_size:(page + 1) * page_size]) for page in range(1, 5)]
        _, early_sizes = placement_pages[1]
        _, full_sizes = placement_pages[2]
        late_free, late_sizes = placement_pages[3]
        assert set(late_sizes) == {101, 102} and 40 in full_sizes and 40 not in early_sizes
        small_space = max(late_sizes.values()) + slot_size
        wide_space = full_sizes[40] + slot_size
        assert all(free < small_space for free, _ in placement_pages[:3])
        assert late_free >= wide_space + 2 * small_space
        protected_pages[placement] = 2

        insert_file = database / f"{insert_placement}.dt"
        image = insert_file.read_bytes()
        assert struct.unpack_from("<II", image) == (0x44415441, 4) and len(image) == 4 * page_size
        insert_hints = (database / f"{insert_placement}.fsm").read_bytes()
        for page in (1, 2):
            free, sizes = heap_page(image[page * page_size:(page + 1) * page_size])
            assert free >= small_space and 1 <= insert_hints[page] <= 100
            assert set(sizes) == set(range(15 * (page - 1) + 1, 15 * page + 1))
        protected_pages[insert_placement] = 1

        @contextmanager
        def locked_page(name):
            token = f"page:info:{name}:{protected_pages[name]}".encode().hex()
            with (database / ".lockmgr" / f"page-{token}.lock").open("r+b") as held:
                # A POSIX byte lock conflicts with the server's OFD lock at
                # byte zero. flock locks a separate namespace on Linux.
                fcntl.lockf(held, fcntl.LOCK_EX | fcntl.LOCK_NB, 1)
                yield

        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as worker:
            pid, _ = client.startup(worker, "alice", "info")

            def work(sql, **expect):
                return query(sql, connection=worker, **expect)

            def point(sql, tag, rows, ready=b"I", name=table):
                with locked_page(name):
                    assert sorted(work(sql, tag=tag, ready=ready, returning=True)) == rows, sql

            def fallback(sql, tag, expected, ready=b"T", name=table):
                with locked_page(name):
                    worker.sendall(client.typed(b"Q", sql.encode() + b"\0"))
                    assert not select.select([worker], [], [], 0.25)[0], (sql, "completed with page held")
                    assert query(f"SELECT state,query FROM pg_stat_activity WHERE pid={pid}") == [["active", sql]]
                    assert not select.select([worker], [], [], 0)[0], (sql, "completed with page held")
                rows = reply(client.read_until_ready(worker), sql, tag=tag, ready=ready, returning=True)
                assert sorted(rows) == expected, (sql, rows)

            def joined_rekey(sql, rekey, tag, name=table_key):
                work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
                query("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
                query(rekey, tag="UPDATE 1", ready=b"T")
                worker.sendall(client.typed(b"Q", sql.encode() + b"\0"))
                deadline = time.monotonic() + 5
                while True:
                    assert not select.select([worker], [], [], 0)[0] and time.monotonic() < deadline, sql
                    locks = query("SELECT * FROM pg_locks", ready=b"T")
                    if any(row[3:] == ["wait", "f"] for row in locks):
                        assert any(row[2].startswith(f"info\x1f{name}:") and row[3:] == ["exclusive", "t"]
                                   for row in locks), locks
                        break
                    time.sleep(0.01)
                assert not select.select([worker], [], [], 0)[0], sql
                query("COMMIT", tag="COMMIT", ready=b"I")
                assert reply(client.read_until_ready(worker), sql, tag=tag, ready=b"T", returning=True) == []
                work("COMMIT", tag="COMMIT", ready=b"I")

            work("SET lock_timeout=800", tag="SET", ready=b"I")
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            point(f"DELETE FROM {placement} WHERE id=101 RETURNING id,v",
                  "DELETE 1", [["101", "303"]], b"T", name=placement)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            point(f"UPDATE {placement} SET v=v+5 WHERE id=101 RETURNING id,v",
                  "UPDATE 1", [["101", "308"]], name=placement)
            point(f"UPDATE {placement} SET v=v+7 WHERE id=40 RETURNING id,v",
                  "UPDATE 1", [["40", "127"]], name=placement)
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            point(f"UPDATE {placement} SET v=v+17 WHERE id=102 RETURNING id,v",
                  "UPDATE 1", [["102", "323"]], b"T", name=placement)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            with locked_page(insert_placement):
                work(f"INSERT INTO {insert_placement} VALUES(2,999,'s')", expected_state="23505", ready=b"I")
            point(f"INSERT INTO {insert_placement} VALUES(101,1001,'s') RETURNING id,v",
                  "INSERT 0 1", [["101", "1001"]], name=insert_placement)
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            point(f"INSERT INTO {insert_placement} VALUES(102,1002,'t') RETURNING id,v",
                  "INSERT 0 1", [["102", "1002"]], b"T", name=insert_placement)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            point(f"UPDATE {table} SET v=777 WHERE id=1 RETURNING id,v", "UPDATE 1", [["1", "777"]])
            point(f"DELETE FROM {table} WHERE id=2 RETURNING id,v", "DELETE 1", [["2", "6"]])
            point(f"UPDATE {table} SET v=776 WHERE id=-1 RETURNING id,v", "UPDATE 1", [["-1", "776"]])
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            point(f"UPDATE {table_key} SET v=778 WHERE id=1 RETURNING id,v",
                  "UPDATE 1", [["1", "778"]], b"T", name=table_key)
            work("COMMIT", tag="COMMIT", ready=b"I")
            point(f"DELETE FROM {table_key} WHERE id=2 RETURNING id,v", "DELETE 1", [["2", "6"]], name=table_key)
            point(f"UPDATE {table_key} t SET v=t.v+s.n FROM {source} s "
                  "WHERE t.id=3 AND t.id=s.id RETURNING t.id,t.v",
                  "UPDATE 1", [["3", "333"]], name=table_key)
            point(f"DELETE FROM {table_key} t USING {source} s WHERE t.id=4 AND t.id=s.id RETURNING t.id,t.v",
                  "DELETE 1", [["4", "12"]], name=table_key)
            point(f"UPDATE {pair} t SET v=t.v+s.n FROM {source} s "
                  "WHERE t.id=3 AND t.v=9 AND t.id=s.id RETURNING t.id,t.v",
                  "UPDATE 1", [["3", "333"]], name=pair)
            point(f"DELETE FROM {pair} t USING {source} s "
                  "WHERE t.id=4 AND t.v=12 AND t.id=s.id RETURNING t.id,t.v",
                  "DELETE 1", [["4", "12"]], name=pair)
            work("BEGIN", tag="BEGIN", ready=b"T")
            point(f"WITH s(id,n) AS (VALUES(5,2)) UPDATE {pair} t SET v=t.v+s.n FROM s "
                  "WHERE t.pad='s' AND t.id=5 AND (t.v=15 AND s.id=t.id) RETURNING t.id,t.v",
                  "UPDATE 1", [["5", "17"]], b"T", name=pair)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("BEGIN", tag="BEGIN", ready=b"T")
            point(f"UPDATE {pair} t SET pad='marked' FROM {source} s "
                  "WHERE s.id=t.id AND t.v=s.n RETURNING t.id,t.v",
                  "UPDATE 2", [["5", "15"], ["6", "18"]], b"T", name=pair)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("BEGIN", tag="BEGIN", ready=b"T")
            point(f"DELETE FROM {pair} t USING {source} s WHERE s.id=t.id AND t.v=s.n RETURNING t.id,t.v",
                  "DELETE 2", [["5", "15"], ["6", "18"]], b"T", name=pair)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            no_source = "AND nextval('integer_point_empty_calls')>0 AND t.id=s.id RETURNING t.id,t.v"
            point(f"UPDATE {table_key} t SET v=CAST(nextval('integer_point_empty_calls') AS INT) "
                  f"FROM {empty_source} s WHERE t.id=5 {no_source}", "UPDATE 0", [], name=table_key)
            point(f"DELETE FROM {table_key} t USING {empty_source} s WHERE t.id=6 {no_source}",
                  "DELETE 0", [], name=table_key)
            assert work("SELECT nextval('integer_point_empty_calls')", tag="SELECT 1") == [["1"]]

            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            rekey = f"UPDATE {table} SET id=-3 WHERE id=3 RETURNING id,v"
            assert work(rekey, tag="UPDATE 1", ready=b"T", returning=True) == [["-3", "9"]]
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("SET lock_timeout=0", tag="SET", ready=b"I")
            fallback(f"UPDATE {table} SET v=5 WHERE id=999 RETURNING id,v", "UPDATE 0", [], ready=b"I")
            fallback(f"DELETE FROM {table} WHERE id=999 RETURNING id,v", "DELETE 0", [], ready=b"I")
            # A missed probe must still demand the source of the original join.
            producer = ("WITH p AS MATERIALIZED (SELECT id,CAST(nextval('integer_point_join_calls') AS INT) AS n "
                        f"FROM {source} ORDER BY id) ")
            fallback(f"{producer}UPDATE {table_key} t SET v=t.v+p.n FROM p "
                     "WHERE t.id=999 AND t.id=p.id RETURNING t.id,t.v", "UPDATE 0", [], ready=b"I", name=table_key)
            assert work("SELECT nextval('integer_point_join_calls')", tag="SELECT 1") == [["5"]]
            fallback(f"{producer}DELETE FROM {table_key} t USING p "
                     "WHERE t.id=999 AND t.id=p.id RETURNING t.id,t.v", "DELETE 0", [], ready=b"I", name=table_key)
            assert work("SELECT nextval('integer_point_join_calls')", tag="SELECT 1") == [["10"]]
            work("SET lock_timeout=800", tag="SET", ready=b"I")
            point(f"{producer}DELETE FROM {pair} t USING p "
                  "WHERE t.id=999 AND t.v=1 AND t.id=p.id RETURNING t.id,t.v",
                  "DELETE 0", [], name=pair)
            assert work("SELECT nextval('integer_point_join_calls')", tag="SELECT 1") == [["15"]]
            point(f"{producer}UPDATE {pair} t SET v=p.n FROM p "
                  "WHERE t.id=999 AND t.v=1 AND t.id=p.id RETURNING t.id,t.v",
                  "UPDATE 0", [], name=pair)
            assert work("SELECT nextval('integer_point_join_calls')", tag="SELECT 1") == [["20"]]
            work("SET lock_timeout=0", tag="SET", ready=b"I")
            # Materialization of every source row precedes assignments even
            # when the index selects the only eligible target immediately.
            failing_source = (f"UPDATE {pair} t SET v=CAST(s.n+nextval('compound_join_set_calls') AS INT) "
                              f"FROM (SELECT id,100/(n-18) AS n FROM {source}) s WHERE ")
            for keys in ("t.id=5 AND t.v=15", "t.id=999 AND t.v=1"):
                work(failing_source + keys + " AND t.id=s.id", expected_state="22012", ready=b"I")
            work("SELECT currval('compound_join_set_calls')", expected_state="55000", ready=b"I")
            # Only a snapshot-visible target demands the source. Put the
            # last visible row beyond the first page, then delete it from a
            # second session while the reader holds its original snapshot.
            sparse = "compound_join_sparse"
            work(f"CREATE TABLE {sparse}(id INT,v INT,pad VARCHAR(504),PRIMARY KEY(id,v))", tag="CREATE TABLE")
            missing_update = failing_source.replace(f"UPDATE {pair} ", f"UPDATE {sparse} ") + (
                "t.id=999 AND t.v=1 AND t.id=s.id")
            work(missing_update, tag="UPDATE 0", ready=b"I")
            work(f"INSERT INTO {sparse} VALUES {wide_values}", tag="INSERT 0 45")
            work("CHECKPOINT", tag="CHECKPOINT")
            sparse_image = (database / f"{sparse}.dt").read_bytes()
            assert 45 not in heap_page(sparse_image[page_size:2 * page_size])[1]
            work(f"DELETE FROM {sparse} WHERE id<45", tag="DELETE 44")
            work(missing_update, expected_state="22012", ready=b"I")
            work("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
            assert work(f"SELECT id FROM {sparse}", tag="SELECT 1", ready=b"T") == [["45"]]
            query(f"DELETE FROM {sparse} WHERE id=45 AND v=135", tag="DELETE 1")
            work(missing_update, expected_state="22012", ready=b"E")
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work(missing_update, tag="UPDATE 0", ready=b"I")
            work("SELECT currval('compound_join_set_calls')", expected_state="55000", ready=b"I")
            work("BEGIN", tag="BEGIN", ready=b"T")
            inserted_source = (f"WITH added AS (INSERT INTO {sparse}(id,v) VALUES(999,1) RETURNING id) "
                               f"DELETE FROM {sparse} t USING added WHERE t.id=999 AND t.v=1 AND t.id=added.id "
                               "RETURNING t.id,t.v")
            assert work(inserted_source, tag="DELETE 0", ready=b"T", returning=True) == []
            assert work(f"SELECT id,v FROM {sparse}", tag="SELECT 1", ready=b"T") == [["999", "1"]]
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            assert work(f"SELECT id,v FROM {sparse}", tag="SELECT 0") == []
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            fallback(f"UPDATE {table_key} t SET v=t.v+s.n FROM {source} s "
                     "WHERE t.id=s.id AND t.id=5 RETURNING t.id,t.v",
                     "UPDATE 1", [["5", "30"]], name=table_key)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("BEGIN ISOLATION LEVEL READ COMMITTED", tag="BEGIN", ready=b"T")
            fallback(f"DELETE FROM {table_key} t USING {source} s WHERE s.id=6 AND t.id=s.id RETURNING t.id,t.v",
                     "DELETE 1", [["6", "18"]], name=table_key)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")

            work("BEGIN", tag="BEGIN", ready=b"T")
            work(f"UPDATE {table} SET v=501 WHERE id=1", tag="UPDATE 1", ready=b"T")
            fallback(f"UPDATE {table} SET v=502 WHERE id=3 RETURNING id,v", "UPDATE 1", [["3", "502"]])
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")

            work("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
            assert work(f"SELECT id,v FROM {table} WHERE id=3", tag="SELECT 1", ready=b"T") == [["3", "9"]]
            query(f"UPDATE {table} SET v=909 WHERE id={count}", tag="UPDATE 1", ready=b"I")
            assert work(f"SELECT id,v FROM {table} WHERE id={count}", tag="SELECT 1", ready=b"T") == [
                [str(count), str(3 * count)]]
            fallback(f"DELETE FROM {table} WHERE id=3 RETURNING id,v", "DELETE 1", [["3", "9"]])
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")

            work("BEGIN", tag="BEGIN", ready=b"T")
            # A bounded primary-key search can find both rows without the
            # unrelated page, just as a point search can.
            point(f"UPDATE {table} SET v=555 WHERE id BETWEEN 4 AND 5 RETURNING id,v",
                  "UPDATE 2", [["4", "555"], ["5", "555"]], ready=b"T")
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("BEGIN", tag="BEGIN", ready=b"T")
            fallback(f"DELETE FROM {table} WHERE v=18 RETURNING id,v", "DELETE 1", [["6", "18"]])
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            work("BEGIN", tag="BEGIN", ready=b"T")
            fallback(f"DELETE FROM {pair} WHERE id=1 RETURNING id,v", "DELETE 2",
                     [["1", "3"], ["1", "9999"]], name=pair)
            work("ROLLBACK", tag="ROLLBACK", ready=b"I")
            # The replacement still joins to its original source on value.
            work("SET lock_timeout=8000", tag="SET", ready=b"I")
            joined_rekey(f"UPDATE {table_key} t SET v=t.v+s.n FROM {source} s "
                         "WHERE t.id=5 AND t.v=s.n RETURNING t.id,t.v",
                         f"UPDATE {table_key} SET id=105 WHERE id=5", "UPDATE 0")
            joined_rekey(f"DELETE FROM {table_key} t USING {source} s "
                         "WHERE t.id=6 AND t.v=s.n RETURNING t.id,t.v",
                         f"UPDATE {table_key} SET id=106 WHERE id=6", "DELETE 0")
            joined_rekey(f"UPDATE {pair} t SET v=t.v+s.n FROM {source} s "
                         "WHERE t.id=5 AND t.v=15 AND t.v=s.n RETURNING t.id,t.v",
                         f"UPDATE {pair} SET id=105 WHERE id=5 AND v=15", "UPDATE 0", name=pair)
            joined_rekey(f"DELETE FROM {pair} t USING {source} s "
                         "WHERE t.id=6 AND t.v=18 AND t.v=s.n RETURNING t.id,t.v",
                         f"UPDATE {pair} SET id=106 WHERE id=6 AND v=18", "DELETE 0", name=pair)

        expected = [["-1", "776"], ["1", "777"], ["3", "9"], ["4", "12"], ["5", "15"], ["6", "18"], [str(count), "909"]]
        statement = f"SELECT id,v FROM {table} WHERE id IN (-3,-1,1,2,3,4,5,6,{count}) ORDER BY id"
        assert query(statement, tag=f"SELECT {len(expected)}", ready=b"I") == expected
        restart_after_crash()
        assert query(statement, tag=f"SELECT {len(expected)}", ready=b"I") == expected
        assert query(f"SELECT id,v FROM {table} WHERE id=-1", tag="SELECT 1", ready=b"I") == [["-1", "776"]]
        assert query(f"SELECT id,v FROM {table} WHERE id=1", tag="SELECT 1", ready=b"I") == [["1", "777"]]
        assert query(f"SELECT id,v FROM {table} WHERE id=2", tag="SELECT 0", ready=b"I") == []
        assert query(f"SELECT id,v FROM {table_key} WHERE id=1", tag="SELECT 1", ready=b"I") == [["1", "778"]]
        assert query(f"SELECT id,v FROM {table_key} WHERE id=2", tag="SELECT 0", ready=b"I") == []
        assert query(f"SELECT id,v FROM {table_key} WHERE id=3", tag="SELECT 1", ready=b"I") == [["3", "333"]]
        assert query(f"SELECT id,v FROM {table_key} WHERE id=4", tag="SELECT 0", ready=b"I") == []
        assert query(f"SELECT id,v FROM {table_key} WHERE id IN (5,6,105,106) ORDER BY id",
                     tag="SELECT 2", ready=b"I") == [["105", "15"], ["106", "18"]]
        assert query(f"SELECT id,v FROM {pair} WHERE id=1 ORDER BY v", tag="SELECT 2", ready=b"I") == [["1", "3"], ["1", "9999"]]
        assert query(f"SELECT id,v FROM {pair} WHERE id IN (3,4,5,6,105,106) ORDER BY id",
                     tag="SELECT 3", ready=b"I") == [["3", "333"], ["105", "15"], ["106", "18"]]
        for key, value in ((40, 127), (101, 308), (102, 306)):
            assert query(f"SELECT id,v FROM {placement} WHERE id={key}", tag="SELECT 1", ready=b"I") == [
                [str(key), str(value)]]
        for predicate, expected in (("id=101", [["101", "1001"]]), ("v=1001", [["101", "1001"]]),
                                    ("id=102", []), ("v=1002", [])):
            assert query(f"SELECT id,v FROM {insert_placement} WHERE {predicate}",
                         tag=f"SELECT {len(expected)}", ready=b"I") == expected
        image = insert_file.read_bytes()
        assert len(image) == 4 * page_size
        assert 101 not in heap_page(image[page_size:2 * page_size])[1]
        assert 101 in heap_page(image[2 * page_size:3 * page_size])[1]
        print("[INSERT PAGE PLACEMENT] busy first hint, indexed rows and cold recovery passed")
        print("[UPDATE REPLACEMENT PLACEMENT] same page, late free space and cold recovery passed")
        print("[INTEGER POINT WRITE] hit, miss, fallback and cold recovery passed")

    try:
        query("CREATE TABLE integer_write (id BIGINT PRIMARY KEY,value BIGINT);")
        query("CREATE INDEX integer_write_value ON integer_write(value);")
        query("INSERT INTO integer_write VALUES ('0001','+0007');")
        analyzed("SELECT id FROM integer_write WHERE id=1;")
        analyzed("SELECT id FROM integer_write WHERE value=7;")
        query("INSERT INTO integer_write VALUES (1,7);", "23505")
        query("INSERT INTO integer_write VALUES ('-0','0000');")
        query("INSERT INTO integer_write VALUES (0,0);", "23505")
        assert sorted(query("SELECT id FROM integer_write;")) == [["0"], ["1"]]
        query("BEGIN;")
        query("UPDATE integer_write SET value='+0008' WHERE id=1;")
        analyzed("SELECT id FROM integer_write WHERE value=8;")
        query("ROLLBACK;")
        analyzed("SELECT id FROM integer_write WHERE id=1 AND value=7;")
        query("REINDEX TABLE integer_write;")
        analyzed("SELECT id FROM integer_write WHERE id=1;")
        query("CREATE TABLE integer_write_pair (a BIGINT,b BIGINT,PRIMARY KEY(a,b));")
        query("INSERT INTO integer_write_pair VALUES ('+0001','0002');")
        query("INSERT INTO integer_write_pair VALUES (1,2);", "23505")
        assert query("SELECT a,b FROM integer_write_pair;") == [["1", "2"]]
        check_point_writes()
        assert query("SELECT 42;") == [["42"]]
        print("[INTEGER INDEX WRITE PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
