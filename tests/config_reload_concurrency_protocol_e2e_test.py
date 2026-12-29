#!/usr/bin/env python3
"""Reload a complete settings file while three sessions query and plan."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import threading

from compat.numeric_type_review import Review


def main():
    review = Review("CONFIG_RELOAD")
    peers = []
    ready = threading.Barrier(4)
    count = 20

    def query(sock, sql):
        result = review.runner.decode_wire_result(review.client.simple_query(sock, sql))
        assert result[1] is None, (sql, result)
        return result[0]

    def reload(first):
        target = Path(review.server["dir"]) / "dbms.conf"
        pending = target.with_suffix(".tmp")
        # A long, non-executable archive setting exercises the background
        # reader while the file changes size. No external archive is created.
        pending.write_text(
            f"work_mem={2048 if first else 8192}\n"
            f"checkpoint_interval={21 if first else 31}\n"
            f"archive_command='disabled/{'x' * (250 if first else 800)}'\n"
            f"query_plan_cache_size={2 if first else 3}\n"
            f"max_parallel_workers_per_gather={2 if first else 0}\n")
        pending.replace(target)
        assert query(review.sock, "SELECT pg_reload_conf()") == [["t"]]

    def run(sock):
        ready.wait(timeout=60)
        for i in range(count):
            if sock is review.sock:
                reload(i % 2)
                continue
            rows = query(sock, "SELECT name,setting FROM pg_settings WHERE name IN "
                               "('work_mem','checkpoint_timeout') ORDER BY name")
            assert rows in ([["checkpoint_timeout", "21"], ["work_mem", "2048"]],
                            [["checkpoint_timeout", "31"], ["work_mem", "8192"]]), rows
            assert query(sock, "SELECT current_setting('work_mem')") in ([["2MB"]], [["8MB"]])
            assert query(sock, "EXPLAIN SELECT * FROM reload_records WHERE id=1")

    try:
        query(review.sock, "CREATE TABLE reload_records(id int PRIMARY KEY,b text)")
        query(review.sock, "INSERT INTO reload_records VALUES(1, 'xyz')")
        reload(True)
        for _ in range(3):
            peer = socket.create_connection(("127.0.0.1", review.server["port"]),
                                            timeout=review.runner.wire_timeout())
            peers.append(peer)
            review.client.startup(peer, "alice", "info")
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(run, [review.sock, *peers]))
        print("[CONFIG RELOAD] concurrent reload and query checks passed")
    finally:
        for peer in peers:
            peer.close()
        review.close()


if __name__ == "__main__":
    main()
