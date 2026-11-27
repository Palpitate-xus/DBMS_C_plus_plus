#!/usr/bin/env python3
"""Exercise array_sort through SQL, stored rows, and extended query results."""

import struct

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire, runner


def sorting_controls(wire):
    for arguments, value, oid in (
        ("ARRAY[3,1,NULL,2]", "{1,2,3,NULL}", 1007),
        ("ARRAY[3,1,NULL,2],true", "{NULL,3,2,1}", 1007),
        ("ARRAY[3,1,NULL,2],false,true", "{NULL,1,2,3}", 1007),
        ("ARRAY[3,1,NULL,2],true,false", "{3,2,1,NULL}", 1007),
        ("ARRAY[3,1,NULL,2],nulls_first=>false,descending=>true", "{3,2,1,NULL}", 1007),
        ("ARRAY[3,1,2],descending:=true", "{3,2,1}", 1007),
        ('descending=>true,"array"=>ARRAY[3,1,2]', "{3,2,1}", 1007),
        ("ARRAY[false,NULL,true]", "{f,t,NULL}", 1000),
        ("ARRAY[(-32768)::smallint,32767,-1]::smallint[]", "{-32768,-1,32767}", 1005),
        ("'{9223372036854775807,-9223372036854775808,0}'::bigint[]",
         "{-9223372036854775808,0,9223372036854775807}", 1016),
        ("ARRAY['2.5000'::numeric,'-10.100','NaN','Infinity','-Infinity']",
         "{-Infinity,-10.100,2.5000,Infinity,NaN}", 1231),
        ("ARRAY['NaN'::float8,'Infinity','-Infinity','-1',NULL]",
         "{-Infinity,-1,Infinity,NaN,NULL}", 1022),
        ("ARRAY['NaN'::real,'1.25','-1.25'],true", "{NaN,1.25,-1.25}", 1021),
        ('ARRAY[\'ß\'::text,\'b\',\'A\'] COLLATE "C"', "{A,b,ß}", 1009),
        ("ARRAY['zzz'::name,'aaa']", "{aaa,zzz}", 1003),
        ("ARRAY['b','aa','a']::char(4)[]", '{"a   ","aa  ","b   "}', 1014),
        ("ARRAY['2026-07-13'::date,'0021-02-01']", "{0021-02-01,2026-07-13}", 1182),
        ("ARRAY['1.2.3.4'::inet,'0.0.0.0']", "{0.0.0.0,1.2.3.4}", 1041),
        ("ARRAY['F/0'::pg_lsn,'10/0','0/f',NULL]", "{0/F,F/0,10/0,NULL}", 3221),
        ("'[0:1][-1:0]={{2,1},{1,2}}'::int[]", "[0:1][-1:0]={{1,2},{2,1}}", 1007),
        ("ARRAY[[2,NULL],[2,1]],false,true", "{{2,1},{2,NULL}}", 1007),
        ("ARRAY[[2,NULL],[2,1]],true,false", "{{2,NULL},{2,1}}", 1007),
        ("ARRAY[[3,2]],false", "{{3,2}}", 1007),
        ("ARRAY[]::json[]", "{}", 199),
        ("ARRAY['null'::json]", '{"null"}', 199),
        ("NULL::int[]", None, 1007),
        ("ARRAY[1,2],NULL", None, 1007),
        ("ARRAY[1,2],true,NULL", None, 1007),
    ):
        wire.query(f"SELECT pg_catalog.array_sort({arguments}) AS v", rows=[(value,)],
                   fields=[("v", oid)])
    for arguments, state in (
        ("NULL", "42804"),
        ("42", "42883"),
        ("ARRAY[1,2],1", "42883"),
        ("ARRAY[1,2],'invalid'", "22P02"),
        ("ARRAY[1,2],nulls_first=>true", "42883"),
        ("ARRAY[1,2],descending=>true,descending=>false", "42601"),
        ('descending=>true,ARRAY[1,2]', "42601"),
        ("ARRAY['null'::json,'{}']", "0A000"),
        ("ARRAY[[NULL::json],[NULL::json]]", "42883"),
    ):
        wire.query(f"SELECT array_sort({arguments}) AS v", tag=None, state=state)

    wire.command("CREATE TEMP TABLE array_sort_example(id int PRIMARY KEY,p pg_lsn[])", "CREATE TABLE")
    wire.command("INSERT INTO array_sort_example VALUES "
                 "(1,'[-2:1]={0/f,10/0,F/0,NULL}'),(2,'{}'),(3,NULL)", "INSERT 0 3")
    wire.query("SELECT array_sort(p) AS v FROM array_sort_example WHERE false",
               fields=[("v", 3221)], tag="SELECT 0")
    wire.query("SELECT array_sort(p,true,false) AS v FROM array_sort_example ORDER BY id",
               rows=[("[-2:1]={10/0,F/0,0/F,NULL}",), ("{}",), (None,)],
               fields=[("v", 3221)], tag="SELECT 3")
    wire.query("UPDATE array_sort_example SET p=array_sort(p,true,false) WHERE id=1 RETURNING p AS v",
               rows=[("[-2:1]={10/0,F/0,0/F,NULL}",)], fields=[("v", 3221)], tag="UPDATE 1")

    def binary_query(sql, array_oid, expected, oids=(), arguments=(), array_input=None):
        if array_input is None:
            bind = wire.bind(arguments=arguments, result_format=1)
        else:
            bind = wire.packet(b"B", b"\0\0" + struct.pack("!HHHi", 1, 1, 1, len(array_input)) +
                               array_input + struct.pack("!HH", 1, 1))
        messages = wire.exchange(wire.parse(sql, oids=oids) + bind +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(messages) == [[expected]], (sql, messages)
        assert wire.client.row_description_fields(messages)[0][3:] == (array_oid, -1, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    binary_query("SELECT array_sort($1,descending=>$2,nulls_first=>$3) AS v", 1007,
                 binary_array(23, [struct.pack("!i", n) for n in (3, 2, 1)] + [None], [(4, -2)]),
                 (1007, 0, 0), (b"[-2:1]={1,NULL,3,2}", b"true", b"false"))
    binary_query("SELECT array_sort(descending=>$1,\"array\"=>ARRAY[3,1,2]) AS v", 1007,
                 binary_array(23, [struct.pack("!i", n) for n in (3, 2, 1)]),
                 arguments=(b"true",))
    binary_query("SELECT array_sort($1) AS v", 1007,
                 binary_array(23, [struct.pack("!i", n) for n in (1, 2, 2, 1)], [(2, 0), (2, -1)]),
                 (1007,), (b"[0:1][-1:0]={{2,1},{1,2}}",))
    binary_query("SELECT array_sort(p) AS v FROM array_sort_example WHERE id=1", 3221,
                 binary_array(3220, [struct.pack("!Q", n) for n in (15, 15 << 32, 16 << 32)] + [None],
                              [(4, -2)]))
    binary_query("SELECT array_sort(p) AS v FROM array_sort_example WHERE id=2", 3221,
                 binary_array(3220, []))
    binary_query("SELECT array_sort(p) AS v FROM array_sort_example WHERE id=3", 3221, None)
    positions = [struct.pack("!Q", n) for n in (0, 1 << 63, (1 << 64) - 1)]
    binary_query("SELECT array_sort($1,false,true) AS v", 3221,
                 binary_array(3220, [None] + positions, [(4, 0)]), (3221,),
                 array_input=binary_array(3220, [positions[2], None, positions[0], positions[1]], [(4, 0)]))

    wire.command("CREATE FUNCTION public.array_sort(integer[]) RETURNS integer[] "
                 "LANGUAGE SQL AS 'SELECT ARRAY[9]'", "CREATE FUNCTION")
    wire.query("SELECT array_sort(ARRAY[2,1]) AS v", rows=[("{9}",)], fields=[("v", 1007)])
    wire.query("SELECT pg_catalog.array_sort(ARRAY[2,1]) AS v", rows=[("{1,2}",)], fields=[("v", 1007)])
    wire.command("DROP FUNCTION public.array_sort(integer[])", "DROP FUNCTION")


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        sorting_controls(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[ARRAY SORT PROTOCOL E2E] passed")
