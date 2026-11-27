#!/usr/bin/env python3
"""Check typed array construction, stored values and PostgreSQL client results."""

import struct

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire, runner


def fill_controls(wire):
    for arguments, value, oid in (
        ("7,ARRAY[2,3]", "{{7,7,7},{7,7,7}}", 1007),
        ("7,ARRAY[3],ARRAY[2]", "[2:4]={7,7,7}", 1007),
        ("7,'[3:3]={2}'::int[],'[-1:-1]={-3}'::int[]", "[-3:-2]={7,7}", 1007),
        ("42,ARRAY[2::smallint]", "{42,42}", 1007),
        ("5.2000::numeric,ARRAY[2]", "{5.2000,5.2000}", 1231),
        ("'NULL'::text,ARRAY[2]", '{"NULL","NULL"}', 1009),
        ("NULL::text,ARRAY[2]", "{NULL,NULL}", 1009),
        ("'a,b'::text,ARRAY[2,2],ARRAY[-1,0]", '[-1:0][0:1]={{"a,b","a,b"},{"a,b","a,b"}}', 1009),
        ("'0/f'::pg_lsn,ARRAY[3]", "{0/F,0/F,0/F}", 3221),
        ("'0/f'::pg_lsn,ARRAY[0,3]", "{}", 3221),
        ("42,ARRAY[1,1,1,1,1,1]", "{{{{{{42}}}}}}", 1007),
        ("7,ARRAY[]::int[],ARRAY[]::int[]", "{}", 1007),
        ("'(1,2),(0,0)'::box,ARRAY[2]", "{(1,2),(0,0);(1,2),(0,0)}", 1020),
    ):
        wire.query(f"SELECT pg_catalog.array_fill({arguments}) AS v", rows=[(value,)],
                   fields=[("v", oid)])
    for arguments, state in (
        ("7", "42883"),
        ("'unknown',ARRAY[2]", "42804"),
        ("NULL,ARRAY[2]", "42804"),
        ("ARRAY[7],ARRAY[2]", "42704"),
        ("7,ARRAY[2::bigint]", "42883"),
        ("7,NULL", "22004"),
        ("7,ARRAY[3],NULL", "22004"),
        ("7,ARRAY[NULL::int]", "22004"),
        ("7,ARRAY[3],ARRAY[NULL::int]", "22004"),
        ("7,ARRAY[[1,2]]", "2202E"),
        ("7,ARRAY[3,1],ARRAY[2]", "2202E"),
        ("7,ARRAY[0,-1]", "54000"),
        ("7,ARRAY[1,1,1,1,1,1,1]", "54000"),
        ("7,ARRAY[1],ARRAY[2147483647]", "54000"),
        ("7,ARRAY[50000,50000]", "54000"),
    ):
        wire.query(f"SELECT array_fill({arguments}) AS v", tag=None, state=state)

    wire.command("CREATE TEMP TABLE array_fill_example(id int PRIMARY KEY,p pg_lsn,d int[],a pg_lsn[])",
                 "CREATE TABLE")
    wire.command("INSERT INTO array_fill_example VALUES (1,'0/f','{2}',array_fill('1/0'::pg_lsn,ARRAY[2]))",
                 "INSERT 0 1")
    wire.query("UPDATE array_fill_example SET a=array_fill(p,d,ARRAY[-2]) WHERE id=1 RETURNING a AS v",
               rows=[("[-2:-1]={0/F,0/F}",)], fields=[("v", 3221)], tag="UPDATE 1")
    wire.query("SELECT array_fill(p,d) AS v FROM array_fill_example WHERE false",
               fields=[("v", 3221)], tag="SELECT 0")
    wire.query("SELECT array_fill(p,d) AS v FROM array_fill_example ORDER BY id",
               rows=[("{0/F,0/F}",)], fields=[("v", 3221)])
    wire.query("SELECT a[-2] AS v FROM array_fill_example WHERE id=1",
               rows=[("0/F",)], fields=[("v", 3220)])

    def binary_query(sql, oids, arguments, array, array_oid):
        messages = wire.exchange(wire.parse(sql, oids=oids) + wire.bind(arguments=arguments, result_format=1) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(messages) == [[array]], messages
        assert wire.client.row_description_fields(messages)[0][3:] == (array_oid, -1, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    position = struct.pack("!Q", 15)
    binary_query("SELECT array_fill($1,$2,$3) AS v", (3220, 1007, 1007),
                 (b"0/f", b"{2}", b"{-1}"), binary_array(3220, [position] * 2, [(2, -1)]), 3221)
    binary_query("SELECT array_fill($1,$2) AS v", (23, 0), (b"42", b"{2}"),
                 binary_array(23, [struct.pack("!i", 42)] * 2), 1007)
    binary_query("SELECT array_fill('0/f'::pg_lsn,$1) AS v", (), (b"{2}",),
                 binary_array(3220, [position] * 2), 3221)
    binary_query("SELECT array_fill(NULL::pg_lsn,ARRAY[2]) AS v", (), (),
                 binary_array(3220, [None, None]), 3221)
    box = struct.pack("!dddd", 1, 2, 0, 0)
    binary_query("SELECT array_fill('(1,2),(0,0)'::box,ARRAY[2]) AS v", (), (),
                 binary_array(603, [box, box]), 1020)
    binary_query("SELECT array_fill(p,d) AS v FROM array_fill_example ORDER BY id", (), (),
                 binary_array(3220, [position, position]), 3221)

    wire.command(
        "CREATE TEMP TABLE array_fill_text(id int PRIMARY KEY,t text,d int[])",
        "CREATE TABLE",
    )
    wire.command("INSERT INTO array_fill_text VALUES (1,'NULL','{32,32}')", "INSERT 0 1")
    expression = "array_fill(t,d,ARRAY[0,-1])"
    row = "{" + ",".join(['"NULL"'] * 32) + "}"
    expected = "[0:31][-1:30]={" + ",".join([row] * 32) + "}"
    wire.query(f"SELECT {expression} AS v FROM array_fill_text", rows=[(expected,)],
               fields=[("v", 1009)])
    wire.query(f"SELECT cardinality({expression}) AS n,array_dims({expression}) AS bounds,"
               f"({expression})[0][-1] AS first FROM array_fill_text",
               rows=[("1024", "[0:31][-1:30]", "NULL")],
               fields=[("n", 23), ("bounds", 25), ("first", 25)])
    binary_query(f"SELECT {expression} AS v FROM array_fill_text", (), (),
                 binary_array(25, [b"NULL"] * 1024, [(32, 0), (32, -1)]), 1009)
    wire.command("UPDATE array_fill_text SET t=NULL WHERE id=1", "UPDATE 1")
    binary_query(f"SELECT {expression} AS v FROM array_fill_text", (), (),
                 binary_array(25, [None] * 1024, [(32, 0), (32, -1)]), 1009)

    for arguments, count in (
        ("7,ARRAY[0,3]", "0"),
        ("NULL::integer,ARRAY[2,3]", "6"),
        ("'NULL'::text,ARRAY[2,3],ARRAY[0,-2]", "6"),
        ("'0/f'::pg_lsn,ARRAY[2,3,2,2,2,2]", "96"),
    ):
        wire.query(f"SELECT cardinality(array_fill({arguments})) AS n",
                   rows=[(count,)], fields=[("n", 23)])
    for arguments, state in (
        ("7,NULL", "22004"),
        ("7,ARRAY[1],ARRAY[NULL::integer]", "22004"),
        ("7,ARRAY[2,3],ARRAY[1]", "2202E"),
        ("7,ARRAY[1],ARRAY[2147483647]", "54000"),
        ("7,ARRAY[50000,50000]", "54000"),
        ("'0123456789abcdef'::text,ARRAY[130000000]", "54000"),
    ):
        wire.query(f"SELECT cardinality(array_fill({arguments})) AS n", tag=None, state=state)
    wire.command("CREATE TEMP SEQUENCE counted_array_calls", "CREATE SEQUENCE")
    next_value = "nextval('counted_array_calls')"
    wire.query(f"SELECT cardinality(array_fill({next_value},ARRAY[{next_value}::int],"
               f"ARRAY[-{next_value}::int])) AS n",
               rows=[("2",)], fields=[("n", 23)])
    wire.query("SELECT currval('counted_array_calls') AS n", rows=[("3",)], fields=[("n", 20)])
    wire.query(f"SELECT cardinality(array_fill({next_value},ARRAY[-{next_value}::int])) AS n",
               tag=None, state="54000")
    wire.query("SELECT currval('counted_array_calls') AS n", rows=[("5",)], fields=[("n", 20)])

    wire.command("CREATE FUNCTION public.array_fill(integer,integer[]) RETURNS integer[] "
                 "LANGUAGE SQL AS 'SELECT ARRAY[9,8,7]'", "CREATE FUNCTION")
    wire.command("SET search_path TO public,pg_catalog", "SET")
    wire.query("SELECT cardinality(array_fill(1,ARRAY[2])) AS n",
               rows=[("3",)], fields=[("n", 23)])
    wire.query("SELECT pg_catalog.cardinality(pg_catalog.array_fill(1,ARRAY[2])) AS n",
               rows=[("2",)], fields=[("n", 23)])
    wire.command("DROP FUNCTION public.array_fill(integer,integer[])", "DROP FUNCTION")


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        fill_controls(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[ARRAY FILL PROTOCOL E2E] passed")
