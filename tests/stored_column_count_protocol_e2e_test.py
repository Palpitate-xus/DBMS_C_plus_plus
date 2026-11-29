#!/usr/bin/env python3
"""Verify counts on a mixed-type heap through SQL and binary result delivery."""

from struct import pack

from session_setting_functions_protocol_e2e_test import Wire, runner


def check_counts(wire, *, check_plan):
    client = wire.client
    wire.command("CREATE TABLE count_events(id integer PRIMARY KEY, addr inet, amount numeric, "
                 "active boolean, note text, tags integer[])", "CREATE TABLE")
    totals = ("SELECT count(*) AS rows, count(addr) AS addresses, count(amount) AS amounts, "
              "count(active) AS flags, count(note) AS notes, count(tags) AS arrays FROM count_events")

    def counts(sql, expected, ready=b"I"):
        for binary in (False, True):
            if binary:
                frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                values = [pack("!q", v) for v in expected]
            else:
                frames = wire.send_statements(sql)
                values = [str(v).encode() for v in expected]
            assert client.data_row_values(frames) == [values], (sql, frames)
            fields = client.row_description_fields(frames)
            assert [(f[3], f[4], f[6]) for f in fields] == [(20, 8, int(binary))] * len(values)
            assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", ready)]

    counts(totals, [0] * 6)
    wire.command("INSERT INTO count_events VALUES (1,'127.0.0.1',0,false,'','{}'),"
                 "(2,NULL,NULL,NULL,'NULL','{NULL}'),(3,'::1',2.5,true,NULL,NULL),"
                 "(4,NULL,NULL,false,NULL,NULL)", "INSERT 0 4")
    counts(totals, [4, 2, 2, 3, 2, 2])
    counts("SELECT count(addr) FILTER (WHERE id >= 2),count(note) FILTER (WHERE active IS NULL) "
           "FROM count_events", [1, 1])
    missing_addresses = "SELECT count(addr),count(*) FROM count_events WHERE addr IS NULL"
    counts(missing_addresses, [0, 2])
    counts("SELECT count(tags) FILTER (WHERE tags IS NOT NULL),count(*) FILTER (WHERE tags IS NULL) "
           "FROM count_events", [2, 2])
    counts("SELECT count(addr) FROM count_events WHERE id+1 >= 3", [1])
    if check_plan:
        for sql in (totals, missing_addresses, "SELECT count(*) FROM count_events"):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in client.data_row_values(frames)]
            assert any("StoredCount" in line for line in plan), plan
            assert all("retainedInputRows" not in line for line in plan), plan

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE count_events SET addr='::1' WHERE id=2", "UPDATE 1", b"T")
    wire.command("DELETE FROM count_events WHERE id=1", "DELETE 1", b"T")
    counts(totals, [3, 2, 1, 2, 1, 1], b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    counts(totals, [4, 2, 2, 3, 2, 2])
    wire.command("CREATE TABLE count_virtual(id integer, addr inet, "
                 "q integer GENERATED ALWAYS AS (10/id) VIRTUAL)", "CREATE TABLE")
    wire.command("INSERT INTO count_virtual(id,addr) VALUES (0,NULL),(2,'::1')", "INSERT 0 2")
    counts("SELECT count(*),count(addr) FROM count_virtual", [2, 1])
    wire.query("SELECT count(q) FROM count_virtual", state="22012", tag=None)


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        check_counts(Wire(client, server["sock"]), check_plan=True)
        print("Stored column counts, NULLs, binary results and rollback passed")
    finally:
        runner.stop_ours(server)
