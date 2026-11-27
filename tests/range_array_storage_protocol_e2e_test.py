#!/usr/bin/env python3
"""Exercise inline and external range array values through normal writes."""

import struct

from array_range_sort_protocol_e2e_test import array_text, binary_array, binary_bind, range_bytes
from copy_protocol_e2e_test import begin_copy
from session_setting_functions_protocol_e2e_test import Wire, runner


def int_range_payload(lo, hi):
    return range_bytes(2, struct.pack("!i", lo), struct.pack("!i", hi))


def storage_controls(wire):
    wire.command("CREATE TEMP TABLE range_storage(id int PRIMARY KEY, a int4range[], note text, "
                 "CHECK (cardinality(a) <= 8192))", "CREATE TABLE")
    for count in (127, 128, 255, 256, 8192):
        fill = f"array_fill('[2,6)'::int4range,ARRAY[{count}])"
        wire.command(f"INSERT INTO range_storage VALUES ({count},{fill},'tail-{count}')", "INSERT 0 1")
    wire.query("SELECT id,cardinality(a) AS n,length(a::text) AS bytes,note "
               "FROM range_storage ORDER BY id",
               rows=[(str(count), str(count), str(8*count + 1), f"tail-{count}")
                     for count in (127, 128, 255, 256, 8192)],
               fields=[("id", 23), ("n", 23), ("bytes", 23), ("note", 25)], tag="SELECT 5")

    cell = int_range_payload(2, 6)
    select = "SELECT a AS v FROM range_storage WHERE id=8192"
    result = wire.exchange(wire.parse(select) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(result) == [[binary_array(3904, [cell] * 8192)]]
    assert wire.client.row_description_fields(result)[0][3:] == (3905, -1, -1, 1)

    # Write a slightly different value with two dimensions and negative bounds.
    bounds = [(2, 0), (4096, -2)]
    tail = int_range_payload(10, 12)
    cells = [cell] * 4096 + [None, tail] + [cell] * 4094
    physical = binary_array(3904, cells, bounds)
    sql = "UPDATE range_storage SET a=$1,note='edited' WHERE id=8192 RETURNING a AS v"
    result = wire.exchange(wire.parse(sql, oids=(3905,)) + binary_bind(wire, physical) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(result) == [[physical]], (sql, [kind for kind, _ in result])
    assert wire.client.row_description_fields(result)[0][3:] == (3905, -1, -1, 1)
    assert result[-2:] == [(b"C", b"UPDATE 1\0"), (b"Z", b"I")]
    row_sql = "SELECT array_dims(a) AS d,cardinality(a) AS n,note FROM range_storage WHERE id=8192"
    wanted = [("[0:1][-2:4093]", "8192", "edited")]
    wire.query(row_sql, rows=wanted, fields=[("d", 25), ("n", 23), ("note", 25)])
    longer = "array_fill('[2,6)'::int4range,ARRAY[8193])"
    wire.query(f"UPDATE range_storage SET a={longer} WHERE id=8192", tag=None, state="23514")
    wire.query(row_sql, rows=wanted)

    copy = "COPY range_storage FROM STDIN"
    begin_copy(wire.client, wire.sock, copy, columns=3)
    cells_in_text = array_text(["[10,12)"] * 1200)
    response = wire.exchange(wire.packet(b"d", f"9000\t{cells_in_text}\tcopy\n".encode()) +
                             wire.packet(b"c"))
    wire.check(copy, response, tag="COPY 1")
    wire.query("SELECT a AS v FROM range_storage WHERE id=9000",
               rows=[(cells_in_text,)], fields=[("v", 3905)])
    wire.command("UPDATE range_storage SET a='{}', note='empty' WHERE id=9000", "UPDATE 1")
    wire.query("SELECT a AS v FROM range_storage WHERE id=9000", rows=[("{}",)], fields=[("v", 3905)])
    wire.command("DELETE FROM range_storage WHERE id=9000", "DELETE 1")

    # The field compared by EXCLUDE follows more than 64 KiB of logical data.
    wire.command("CREATE TEMP TABLE range_excluded(id int PRIMARY KEY,a int4range[],note text,"
                 "CONSTRAINT no_repeated_note EXCLUDE USING btree (note WITH =))", "CREATE TABLE")
    wire.command("INSERT INTO range_excluded VALUES "
                 "(1,array_fill('[2,6)'::int4range,ARRAY[8192]),'first'),"
                 "(2,array_fill('[3,5)'::int4range,ARRAY[8192]),'second')", "INSERT 0 2")
    wire.query("UPDATE range_excluded SET note='second' WHERE id=1", tag=None, state="23P01")
    wire.command("UPDATE range_excluded SET note='kept' WHERE id=1", "UPDATE 1")
    wire.query("SELECT id,cardinality(a) AS n,note FROM range_excluded ORDER BY id",
               rows=[("1", "8192", "kept"), ("2", "8192", "second")],
               fields=[("id", 23), ("n", 23), ("note", 25)], tag="SELECT 2")

    for name, spec, text in (
        ("int8range", "[-20000000000,10000000000)", "[-20000000000,10000000000)"),
        ("numrange", "[1.2000,9.5000]", "[1.2000,9.5000]"),
        ("daterange", "[2000-01-01,2001-01-01)", "[2000-01-01,2001-01-01)"),
        ("tsrange", '["2000-01-01 00:00:00",infinity)', '["2000-01-01 00:00:00",infinity)'),
        ("tstzrange", '["2000-01-01 01:00:00+01",infinity)', '["2000-01-01 00:00:00+00",infinity)'),
    ):
        table = "stored_" + name
        expected = array_text([text] * 160)
        wire.command(f"CREATE TEMP TABLE {table}(a {name}[])", "CREATE TABLE")
        wire.command(f"INSERT INTO {table} VALUES (array_fill('{spec}'::{name},ARRAY[160]))", "INSERT 0 1")
        wire.query(f"SELECT a::text AS v FROM {table}", rows=[(expected,)], fields=[("v", 25)])


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        storage_controls(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[RANGE ARRAY STORAGE PROTOCOL E2E] passed")
