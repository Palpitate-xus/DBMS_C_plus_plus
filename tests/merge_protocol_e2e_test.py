#!/usr/bin/env python3
"""MERGE branches, RETURNING, fail-closed sources, and atomic rollback."""

import importlib.util
from pathlib import Path
from random import Random
import select
import socket
import struct
from time import monotonic, sleep


def checked_queries(runner, client, sock):
    def check(sql, *, rows=(), tag=None, state=None, types=(), names=(), ready=b"I"):
        frames = client.simple_query(sock, sql)
        actual, code, message, labels, command, oids = runner.decode_wire_result(
            frames, include_types=True)
        assert (code, command, labels, oids, frames[-1]) == (
            state, tag, list(names), list(types), (b"Z", ready)), (sql, message, frames)
        assert sorted(map(tuple, actual), key=repr) == sorted(rows, key=repr), (sql, actual, rows)
    return check


def check_integer_candidates(runner, client, sock, *, check_evaluation_order=True):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE merge_int_target(id int PRIMARY KEY,k bigint,n int)", tag="CREATE TABLE")
    check("INSERT INTO merge_int_target VALUES (1,'-9223372036854775808'::bigint,10),"
          "(2,9007199254740993,20),(3,9007199254740992,30),(4,NULL,40),(5,9007199254740993,50)",
          tag="INSERT 0 5")
    check("MERGE INTO merge_int_target AS t USING "
          "(VALUES (6,'-9223372036854775808'::bigint,11),(7,9007199254740993,22),"
          "(8,9223372036854775807,88),(9,NULL,99)) AS s(i,source_k,v) ON s.source_k=t.k "
          "WHEN MATCHED THEN UPDATE SET n=s.v "
          "WHEN NOT MATCHED BY TARGET AND s.source_k IS NOT NULL THEN INSERT (id,k,n) VALUES (s.i,s.source_k,s.v) "
          "WHEN NOT MATCHED BY SOURCE AND t.id=3 THEN DELETE "
          "RETURNING merge_action() AS action,t.id,t.n,s.source_k",
          rows=[("UPDATE", "1", "11", "-9223372036854775808"), ("UPDATE", "2", "22", "9007199254740993"),
                ("UPDATE", "5", "22", "9007199254740993"), ("INSERT", "8", "88", "9223372036854775807"),
                ("DELETE", "3", "30", None)], names=("action", "id", "n", "source_k"),
          types=(25, 23, 23, 20), tag="MERGE 5")
    check("SELECT id,n FROM merge_int_target ORDER BY id",
          rows=[("1", "11"), ("2", "22"), ("4", "40"), ("5", "22"), ("8", "88")],
          names=("id", "n"), types=(23, 23), tag="SELECT 5")

    check("CREATE TABLE merge_int_residual(id int PRIMARY KEY,k bigint,n int)", tag="CREATE TABLE")
    check("CREATE TABLE merge_int_source(k smallint,threshold int,v int)", tag="CREATE TABLE")
    check("INSERT INTO merge_int_residual VALUES (1,7,10),(2,7,20),(4,NULL,40)", tag="INSERT 0 3")
    check("INSERT INTO merge_int_source VALUES (7,2,42),(8,0,99),(NULL,0,100)", tag="INSERT 0 3")
    check("MERGE INTO merge_int_residual AS t USING merge_int_source AS s ON t.k=s.k AND t.id>=s.threshold "
          "WHEN MATCHED THEN UPDATE SET n=s.v "
          "WHEN NOT MATCHED AND s.k IS NOT NULL THEN INSERT (id,k,n) VALUES (3,s.k,s.v) "
          "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET n=t.n+100 "
          "RETURNING t.id,t.n",
          rows=[("1", "110"), ("2", "42"), ("3", "99"), ("4", "140")],
          names=("id", "n"), types=(23, 23), tag="MERGE 4")
    check("MERGE INTO merge_int_residual AS t USING (VALUES (7),(8)) AS s(k) ON t.k=s.k OR t.k IS NULL "
          "WHEN MATCHED AND s.k=7 THEN UPDATE SET n=t.n+1 RETURNING t.id,t.n",
          rows=[("1", "111"), ("2", "43"), ("4", "141")], names=("id", "n"), types=(23, 23), tag="MERGE 3")

    if check_evaluation_order:
        check("CREATE TABLE merge_int_nulls(id int PRIMARY KEY,k int)", tag="CREATE TABLE")
        check("INSERT INTO merge_int_nulls VALUES (1,1),(2,2),(3,NULL)", tag="INSERT 0 3")
        check("CREATE SEQUENCE merge_int_after", tag="CREATE SEQUENCE")
        check("CREATE SEQUENCE merge_int_before", tag="CREATE SEQUENCE")
        base = "MERGE INTO merge_int_nulls AS t USING (VALUES (1),(NULL)) AS s(key) ON "
        action = " WHEN MATCHED THEN UPDATE SET id=t.id"
        check(base + "t.k=s.key AND nextval('merge_int_after')>0" + action, tag="MERGE 1")
        check(base + "nextval('merge_int_before')>0 AND t.k=s.key" + action, tag="MERGE 1")
        check("SELECT nextval('merge_int_after') AS later,nextval('merge_int_before') AS earlier",
              rows=[("6", "7")], names=("later", "earlier"), types=(20, 20), tag="SELECT 1")


def check_values_source(runner, client, sock):
    check = checked_queries(runner, client, sock)

    check("CREATE TABLE merge_values_target (id int PRIMARY KEY, payload text UNIQUE)", tag="CREATE TABLE")
    check("INSERT INTO merge_values_target VALUES (1,'old'),(4,'remove')", tag="INSERT 0 2")
    check(
        'MERGE INTO merge_values_target AS dst USING '
        '''(VALUES (1, ''::text, 'upper', 11::bigint), (2, NULL, 'second', 12), '''
        '''(3, 'NULL', NULL, 13)) AS "Input"(key, "value", "Value", n) '''
        '''ON dst.id = "Input".key WHEN MATCHED THEN UPDATE SET payload = "Input"."value" '''
        '''WHEN NOT MATCHED BY TARGET THEN INSERT (id,payload) VALUES (key,"Input"."value") '''
        '''WHEN NOT MATCHED BY SOURCE THEN DELETE '''
        '''RETURNING merge_action() AS action, dst.id, dst.payload, "Input"."value" AS input, '''
        '''"Input"."Value" AS extra, "Input".n''',
        rows=[("UPDATE", "1", "", "", "upper", "11"),
              ("INSERT", "2", None, None, "second", "12"),
              ("INSERT", "3", "NULL", "NULL", None, "13"),
              ("DELETE", "4", "remove", None, None, None)],
        names=("action", "id", "payload", "input", "extra", "n"),
        types=(25, 23, 25, 25, 25, 20), tag="MERGE 4")

    check("MERGE INTO merge_values_target AS dst USING (VALUES (5, 'no alias')) "
          "ON dst.id=column1 WHEN NOT MATCHED THEN INSERT (id,payload) VALUES (column1,column2) "
          "RETURNING column2", rows=[("no alias",)], names=("column2",), types=(25,), tag="MERGE 1")

    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_values_save", tag="SAVEPOINT", ready=b"T")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1,'different'),(6,'NULL')) AS s(k,v) "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET payload=s.v "
          "WHEN NOT MATCHED THEN INSERT (id,payload) VALUES (s.k,s.v)", state="23505", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_values_save", tag="ROLLBACK", ready=b"T")
    check("COMMIT", tag="COMMIT")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1,'a'),(1,'b')) AS s(k,v) "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET payload=s.v", state="21000")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1),(2,3)) AS s(k) "
          "ON false WHEN MATCHED THEN DO NOTHING", state="42601")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1)) AS s(k,v) "
          "ON false WHEN MATCHED THEN DO NOTHING", state="42P10")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1)) AS s(id) "
          "ON id=s.id WHEN MATCHED THEN DO NOTHING", state="42702")
    check("MERGE INTO merge_values_target AS t USING (VALUES (1),('bad')) AS s(k) "
          "ON t.id=s.k WHEN MATCHED THEN DO NOTHING", state="22P02")
    check("SELECT id,payload FROM merge_values_target ORDER BY id",
          rows=[("1", ""), ("2", None), ("3", "NULL"), ("5", "no alias")],
          names=("id", "payload"), types=(23, 25), tag="SELECT 4")

    check("CREATE SEQUENCE merge_values_seq", tag="CREATE SEQUENCE")
    check("MERGE INTO merge_values_target AS t USING (VALUES (7,nextval('merge_values_seq')),"
          "(8,nextval('merge_values_seq'))) AS s(k,v) ON t.id=s.k "
          "WHEN NOT MATCHED THEN INSERT (id,payload) VALUES (s.k,s.v::text || ' seq') "
          "RETURNING s.v AS first_value,s.v AS same_value",
          rows=[("1", "1"), ("2", "2")], names=("first_value", "same_value"),
          types=(20, 20), tag="MERGE 2")
    check("SELECT nextval('merge_values_seq') AS next", rows=[("3",)],
          names=("next",), types=(20,), tag="SELECT 1")

    sql = ("MERGE INTO merge_values_target AS t USING (VALUES ($1::int,$2::bigint)) AS s(k,v) "
           "ON t.id=s.k WHEN NOT MATCHED THEN INSERT (id,payload) VALUES (s.k,'binary') RETURNING s.v")
    name = b"merge_inline\0"
    sync = client.typed(b"S")
    parse = client.typed(b"P", name + sql.encode() + b"\0" + struct.pack("!HII", 2, 23, 20))
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == struct.pack("!HII", 2, 23, 20), described
    assert client.row_description_fields(described) == [(b"v", 0, 0, 20, 8, -1, 0)], described
    arguments = (struct.pack("!HHH", 1, 1, 2) + struct.pack("!ii", 4, 9) +
                 struct.pack("!iq", 8, 9000000000) + struct.pack("!HH", 1, 1))
    bind = client.typed(b"B", b"\0" + name + arguments)
    sock.sendall(bind + client.typed(b"D", b"P\0") + client.typed(b"E", b"\0" + bytes(4)) + sync)
    executed = client.read_until_ready(sock)
    assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
    assert client.row_description_fields(executed) == [(b"v", 0, 0, 20, 8, -1, 1)], executed
    assert client.data_row_values(executed) == [[struct.pack("!q", 9000000000)]], executed
    assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed

    check("CREATE TABLE merge_values_private (v text)", tag="CREATE TABLE")
    check("INSERT INTO merge_values_private VALUES ('permitted')", tag="INSERT 0 1")
    check("CREATE ROLE merge_values_reader", tag="CREATE ROLE")
    check("GRANT SELECT ON merge_values_target TO merge_values_reader", tag="GRANT")
    check("GRANT UPDATE ON merge_values_target TO merge_values_reader", tag="GRANT")
    access = ("MERGE INTO merge_values_target AS t USING "
              "(VALUES (1,(SELECT v FROM merge_values_private))) AS s(k,v) "
              "ON t.id=s.k WHEN MATCHED THEN UPDATE SET payload=s.v")
    check("SET ROLE merge_values_reader", tag="SET")
    check(access, state="42501")
    check("SELECT payload FROM merge_values_target WHERE id=1", rows=[("",)],
          names=("payload",), types=(25,), tag="SELECT 1")
    check("RESET ROLE", tag="RESET")
    check("GRANT SELECT ON merge_values_private TO merge_values_reader", tag="GRANT")
    check("SET ROLE merge_values_reader", tag="SET")
    check(access, tag="MERGE 1")
    check("SELECT payload FROM merge_values_target WHERE id=1", rows=[("permitted",)],
          names=("payload",), types=(25,), tag="SELECT 1")
    check("RESET ROLE", tag="RESET")


def check_select_source(runner, client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE merge_query_target(id int PRIMARY KEY, amount bigint UNIQUE, label text)",
          tag="CREATE TABLE")
    check("CREATE TABLE merge_query_input(id int, units int, label text, active boolean)", tag="CREATE TABLE")
    check("INSERT INTO merge_query_input VALUES (1,11,'active',true),(2,22,NULL,true),"
          "(3,33,'inactive',false),(5,55,'late',true)", tag="INSERT 0 4")
    check("INSERT INTO merge_query_target VALUES (1,10,'old'),(4,40,'remove')", tag="INSERT 0 2")
    check("MERGE INTO merge_query_target AS t USING "
          '(SELECT id,units::bigint,label FROM merge_query_input WHERE active ORDER BY id LIMIT 2) AS "Input"(key,v) '
          'ON t.id="Input".key WHEN MATCHED THEN UPDATE SET amount="Input".v,label="Input".label '
          'WHEN NOT MATCHED THEN INSERT (id,amount,label) VALUES ("Input".key,"Input".v,"Input".label) '
          'WHEN NOT MATCHED BY SOURCE THEN DELETE '
          'RETURNING merge_action() AS action,t.id,t.amount,"Input".label AS input',
          rows=[("UPDATE", "1", "11", "active"), ("INSERT", "2", "22", None), ("DELETE", "4", "40", None)],
          names=("action", "id", "amount", "input"), types=(25, 23, 20, 25), tag="MERGE 3")

    check("CREATE TABLE merge_query_labels(id int PRIMARY KEY, title text)", tag="CREATE TABLE")
    check("INSERT INTO merge_query_labels VALUES (1,'joined'),(8,'unused')", tag="INSERT 0 2")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT a.id AS k,b.title FROM merge_query_input a LEFT JOIN merge_query_labels b ON a.id=b.id "
          "WHERE a.id<=2) s ON t.id=s.k WHEN MATCHED THEN UPDATE SET label=s.title RETURNING t.id,s.title",
          rows=[("1", "joined"), ("2", None)], names=("id", "title"), types=(23, 25), tag="MERGE 2")

    check("MERGE INTO merge_query_target AS t USING "
          "(WITH inputs AS (SELECT id,units FROM merge_query_input WHERE active) "
          "SELECT 5 AS k,sum(units) AS v FROM inputs WHERE id=5) s "
          "ON t.id=s.k WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.k,s.v) RETURNING s.v",
          rows=[("55",)], names=("v",), types=(20,), tag="MERGE 1")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT id+10 AS k,amount+100 AS v FROM merge_query_target WHERE id<3) s "
          "ON t.id=s.k WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.k,s.v)", tag="MERGE 2")
    check("MERGE INTO merge_query_target AS t USING (SELECT) ON false "
          "WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (6,66)", tag="MERGE 1")
    check("MERGE INTO merge_query_target AS t USING (SELECT id FROM merge_query_input LIMIT 0) AS s "
          "ON t.id=s.id WHEN MATCHED THEN DELETE", tag="MERGE 0")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT id AS k FROM merge_query_input WHERE id=1 UNION ALL SELECT 2) AS s "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET label=t.label RETURNING s.k",
          rows=[("1",), ("2",)], names=("k",), types=(23,), tag="MERGE 2")
    check("MERGE INTO merge_query_target AS t USING (SELECT 1 AS k) AS s(k,v) "
          "ON false WHEN MATCHED THEN DO NOTHING", state="42P10")
    check("MERGE INTO merge_query_target AS t USING (SELECT id AS k,id+1 AS k FROM merge_query_input) AS s "
          "ON t.id=s.k WHEN MATCHED THEN DO NOTHING", state="42702")
    check("MERGE INTO merge_query_target AS t USING (SELECT t.id AS k) AS s "
          "ON t.id=s.k WHEN MATCHED THEN DO NOTHING", state="42P01")
    check("MERGE INTO merge_query_target AS t USING "
          "(WITH unused AS (INSERT INTO merge_query_labels VALUES (7,'unwritten') RETURNING id) "
          "SELECT 1 AS k) AS s ON t.id=s.k WHEN MATCHED THEN UPDATE SET amount=1000", state="0A000")
    check("SELECT id FROM merge_query_labels WHERE id=7", names=("id",), types=(23,), tag="SELECT 0")

    check("CREATE TABLE merge_query_conflict(k int, v bigint)", tag="CREATE TABLE")
    check("INSERT INTO merge_query_conflict VALUES (1,1111),(1,1112),(7,22)", tag="INSERT 0 3")
    check("MERGE INTO merge_query_target AS t USING (SELECT k,v FROM merge_query_conflict WHERE k=1) AS s "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET amount=s.v", state="21000")
    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_query_save", tag="SAVEPOINT", ready=b"T")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT k,v FROM merge_query_conflict ORDER BY k,v OFFSET 1) AS s "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET amount=s.v "
          "WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.k,s.v)", state="23505", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_query_save", tag="ROLLBACK", ready=b"T")
    check("COMMIT", tag="COMMIT")
    check("SELECT id,amount,label FROM merge_query_target ORDER BY id",
          rows=[("1", "11", "joined"), ("2", "22", None), ("5", "55", None), ("6", "66", None),
                ("11", "111", None), ("12", "122", None)],
          names=("id", "amount", "label"), types=(23, 20, 25), tag="SELECT 6")

    sql = ("MERGE INTO merge_query_target AS t USING "
           "(SELECT id,units+$1::bigint AS v FROM merge_query_input WHERE id=$2::int) AS s(k) "
           "ON t.id=s.k WHEN MATCHED THEN UPDATE SET amount=s.v RETURNING s.k,s.v")
    oid_frames = client.simple_query(sock, "SELECT 'merge_query_input'::regclass::oid")
    input_oid = int(client.data_row_values(oid_frames)[0][0])
    name = b"merge_select\0"
    sync = client.typed(b"S")
    parameter_types = struct.pack("!HII", 2, 20, 23)
    parse = client.typed(b"P", name + sql.encode() + b"\0" + parameter_types)
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameter_types, described
    assert client.row_description_fields(described) == [
        (b"k", input_oid, 1, 23, 4, -1, 0), (b"v", 0, 0, 20, 8, -1, 0)], described
    for key, increment, result in [(1, 9000000000, 9000000011), (2, -9000000000, -8999999978)]:
        arguments = (struct.pack("!HHH", 1, 1, 2) + struct.pack("!iqii", 8, increment, 4, key) +
                     struct.pack("!HH", 1, 1))
        bind = client.typed(b"B", b"\0" + name + arguments)
        sock.sendall(bind + client.typed(b"D", b"P\0") + client.typed(b"E", b"\0" + bytes(4)) + sync)
        executed = client.read_until_ready(sock)
        assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
        assert client.row_description_fields(executed) == [
            (b"k", input_oid, 1, 23, 4, -1, 1), (b"v", 0, 0, 20, 8, -1, 1)], executed
        assert client.data_row_values(executed) == [[struct.pack("!i", key), struct.pack("!q", result)]], executed
        assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed

    check("CREATE ROLE merge_query_reader", tag="CREATE ROLE")
    check("GRANT SELECT ON merge_query_target TO merge_query_reader", tag="GRANT")
    check("GRANT UPDATE ON merge_query_target TO merge_query_reader", tag="GRANT")
    check("ALTER TABLE merge_query_input ENABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
    check("CREATE POLICY merge_query_visible ON merge_query_input FOR SELECT TO merge_query_reader USING (id=2)",
          tag="CREATE POLICY")
    access = ("MERGE INTO merge_query_target AS t USING (SELECT id,units FROM merge_query_input) AS s "
              "ON t.id=s.id WHEN MATCHED THEN UPDATE SET amount=s.units")
    check("SET ROLE merge_query_reader", tag="SET")
    check(access, state="42501")
    check("RESET ROLE", tag="RESET")
    check("GRANT SELECT(id) ON merge_query_input TO merge_query_reader", tag="GRANT")
    check("SET ROLE merge_query_reader", tag="SET")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT x.renamed FROM merge_query_input AS x(renamed)) AS s "
          "ON t.id=s.renamed WHEN MATCHED THEN UPDATE SET label=t.label RETURNING t.id",
          rows=[("2",)], names=("id",), types=(23,), tag="MERGE 1")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT x.id FROM merge_query_input AS x(renamed,id)) AS s "
          "ON true WHEN MATCHED THEN UPDATE SET amount=s.id", state="42501")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT x.id FROM merge_query_input AS x WHERE x.units=22) AS s "
          "ON t.id=s.id WHEN MATCHED THEN UPDATE SET label=t.label", state="42501")
    check("RESET ROLE", tag="RESET")
    check("REVOKE SELECT(id) ON merge_query_input FROM merge_query_reader", tag="REVOKE")
    check("GRANT SELECT ON merge_query_input TO merge_query_reader", tag="GRANT")
    check("SET ROLE merge_query_reader", tag="SET")
    check(access, tag="MERGE 1")
    check("SELECT id,amount FROM merge_query_target WHERE id<=2",
          rows=[("1", "9000000011"), ("2", "22")], names=("id", "amount"), types=(23, 20), tag="SELECT 2")
    check("RESET ROLE", tag="RESET")


def check_select_source_rejections(runner, client, sock):
    check = checked_queries(runner, client, sock)
    check("MERGE INTO merge_query_target AS t USING "
          "(WITH RECURSIVE counter AS (SELECT 1 AS k UNION ALL SELECT k+1 FROM counter WHERE k<2) "
          "SELECT k FROM counter) AS s ON t.id=s.k WHEN MATCHED THEN DELETE", state="0A000")
    check("MERGE INTO merge_query_target AS t USING "
          "(SELECT id AS k,SUM(units) AS v FROM merge_query_input GROUP BY id) AS s "
          "ON t.id=s.k WHEN MATCHED AND s.v>11 THEN UPDATE SET amount=t.amount RETURNING t.id,s.v",
          rows=[("2", "22"), ("5", "55")], names=("id", "v"), types=(23, 20), tag="MERGE 2")
    check("SELECT id FROM merge_query_target ORDER BY id",
          rows=[("1",), ("2",), ("5",), ("6",), ("11",), ("12",)],
          names=("id",), types=(23,), tag="SELECT 6")


def check_primary_key_targets(runner, client, sock, *, reference=False):
    check = checked_queries(runner, client, sock)
    table = "merge_probe_target"
    check(f"CREATE TABLE {table}(id bigint PRIMARY KEY, qty int CHECK(qty<5000), label text)", tag="CREATE TABLE")
    long_label = "".join(Random(17).choices("0123456789abcdefghijklmnopqrstuvwxyz", k=9000))
    short_label = "x" * 48
    check("BEGIN", tag="BEGIN", ready=b"T")
    for first in range(1, 1025, 128):
        batch = ",".join(f"({i},{i},'{long_label if i == 5 else short_label}')" for i in range(first, first+128))
        check(f"INSERT INTO {table} VALUES " + batch, tag="INSERT 0 128", ready=b"T")
    check(f"INSERT INTO {table} VALUES ('-9223372036854775808'::bigint,1,'NULL'),"
          "(9223372036854775807,2,NULL)", tag="INSERT 0 2", ready=b"T")
    check("COMMIT", tag="COMMIT")

    def counts():
        frames = client.simple_query(sock, "SELECT * FROM pg_stat_tables")
        rows, state, message, _, _ = runner.decode_wire_result(frames)
        assert state is None, message
        entry = next(row for row in rows if row[0] == table)
        return tuple(int(counter) for counter in entry[3:5])

    def merge(source, actions, *, indexed, **expected):
        before = counts() if not reference and indexed is not None else None
        check(f"MERGE INTO {table} AS t USING {source} " + actions, **expected)
        if before is not None:
            delta = tuple(end-start for end, start in zip(counts(), before))
            assert delta == indexed, (source, actions, delta, indexed)

    field_names, field_types = ("id", "qty", "label"), (20, 23, 25)
    merge("(SELECT k,v FROM (VALUES ('-9223372036854775808'::bigint,11),"
          "(5,55),(6,66),(9223372036854775807,22),(9000,99)) AS input(k,v)) AS s",
          "ON t.id=s.k AND t.id<>6 WHEN MATCHED THEN UPDATE SET qty=s.v RETURNING t.id,t.qty,t.label",
          indexed=(1, 4), rows=[("-9223372036854775808", "11", "NULL"), ("5", "55", long_label),
                               ("9223372036854775807", "22", None)],
          names=field_names, types=field_types, tag="MERGE 3")
    merge("(VALUES (17::smallint)) s(k)", "ON s.k=t.id WHEN MATCHED THEN DELETE RETURNING t.id",
          indexed=(1, 1), rows=[("17",)], names=("id",), types=(20,), tag="MERGE 1")
    merge("(VALUES (9000)) s(k)", "ON t.id=s.k WHEN NOT MATCHED THEN INSERT (id,qty) VALUES (s.k,99)",
          indexed=(1, 0), tag="MERGE 1")
    merge("(VALUES (31),(31)) s(k)", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=qty+1",
          indexed=(1, 1), state="21000")
    merge("(VALUES (31,47),(32,5000)) s(k,v)", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=s.v",
          indexed=None, state="23514")
    check(f"SELECT id,qty FROM {table} WHERE id IN (31,32)", rows=[("31", "31"), ("32", "32")],
          names=("id", "qty"), types=(20, 23), tag="SELECT 2")
    check("CREATE TABLE merge_probe_source(k int)", tag="CREATE TABLE")
    check("INSERT INTO merge_probe_source VALUES (5),(NULL)", tag="INSERT 0 2")
    merge("merge_probe_source s", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=qty+1",
          indexed=(1, 1), tag="MERGE 1")
    merge("(VALUES (36,true),(37,false)) s(k,discard)",
          "ON t.id=s.k WHEN MATCHED AND s.discard THEN DELETE "
          "WHEN MATCHED THEN UPDATE SET qty=qty+1 RETURNING t.id,t.qty",
          indexed=(1, 2), rows=[("36", "36"), ("37", "38")], names=("id", "qty"), types=(20, 23), tag="MERGE 2")
    merge("(VALUES (5),(NULL)) s(k)", "ON t.id=s.k AND t.qty>0 WHEN MATCHED THEN UPDATE SET qty=56",
          indexed=(0, 0), tag="MERGE 1")
    merge("(VALUES (5)) s(k)", "ON t.id=s.k WHEN NOT MATCHED BY SOURCE AND t.id=9 THEN UPDATE SET qty=90",
          indexed=(0, 0), tag="MERGE 1")
    check("BEGIN ISOLATION LEVEL SERIALIZABLE", tag="BEGIN", ready=b"T")
    merge("(VALUES (5)) s(k)", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=57",
          indexed=(0, 0), tag="MERGE 1", ready=b"T")
    check("ROLLBACK", tag="ROLLBACK")
    check("BEGIN", tag="BEGIN", ready=b"T")
    check(f"UPDATE {table} SET id=9999 WHERE id=35", tag="UPDATE 1", ready=b"T")
    merge("(VALUES (9999)) s(k)", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=3 RETURNING t.id",
          indexed=(0, 0), rows=[("9999",)], names=("id",), types=(20,), tag="MERGE 1", ready=b"T")
    check("ROLLBACK", tag="ROLLBACK")

    check("CREATE ROLE merge_probe_reader", tag="CREATE ROLE")
    check(f"GRANT SELECT ON {table} TO merge_probe_reader", tag="GRANT")
    check(f"GRANT UPDATE ON {table} TO merge_probe_reader", tag="GRANT")
    check(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY", tag="ALTER TABLE")
    check(f"CREATE POLICY merge_probe_visible ON {table} FOR SELECT TO merge_probe_reader USING(id=5)",
          tag="CREATE POLICY")
    check(f"CREATE POLICY merge_probe_writable ON {table} FOR UPDATE TO merge_probe_reader USING(id=5)",
          tag="CREATE POLICY")
    check("SET ROLE merge_probe_reader", tag="SET")
    merge("(VALUES (5),(6)) s(k)", "ON t.id=s.k WHEN MATCHED THEN UPDATE SET qty=200 RETURNING t.id,t.qty",
          indexed=None, rows=[("5", "200")], names=("id", "qty"), types=(20, 23), tag="MERGE 1")
    check("RESET ROLE", tag="RESET")
    check(f"SELECT id,qty FROM {table} WHERE id IN (5,6,9,17,35,9000,9999)",
          rows=[("5", "200"), ("6", "6"), ("9", "90"), ("35", "35"), ("9000", "99")],
          names=("id", "qty"), types=(20, 23), tag="SELECT 5")


def check_insert_actions(runner, client, sock):
    check = checked_queries(runner, client, sock)
    table = "merge_default_target"
    check(f"CREATE TABLE {table}(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
          "qty int DEFAULT 7 CHECK(qty>0), label text DEFAULT 'restock', "
          "twice int GENERATED ALWAYS AS (qty*2) STORED)", tag="CREATE TABLE")
    check("CREATE SEQUENCE merge_default_unused", tag="CREATE SEQUENCE")
    fields = dict(names=("id", "qty", "label", "twice"), types=(20, 23, 25, 23))
    prefix = f"MERGE INTO {table} AS t USING (VALUES (1)) AS s(k) ON false WHEN NOT MATCHED THEN "
    returning = " RETURNING t.id,t.qty,t.label,t.twice"
    check(prefix + "INSERT VALUES (DEFAULT,11)" + returning,
          rows=[("1", "11", "restock", "22")], tag="MERGE 1", **fields)
    check(prefix + "INSERT (label,qty) VALUES (NULL,DEFAULT)" + returning,
          rows=[("2", "7", None, "14")], tag="MERGE 1", **fields)
    check(prefix + "INSERT DEFAULT VALUES" + returning,
          rows=[("3", "7", "restock", "14")], tag="MERGE 1", **fields)
    check(f"MERGE INTO {table} AS t USING (VALUES (50,4,true),(900,5,false)) AS s(k,v,explicit_id) ON false "
          "WHEN NOT MATCHED AND s.explicit_id THEN INSERT OVERRIDING SYSTEM VALUE VALUES (s.k,s.v,DEFAULT,DEFAULT) "
          "WHEN NOT MATCHED THEN INSERT (id,qty) OVERRIDING USER VALUE "
          "VALUES (s.k+nextval('merge_default_unused'),s.v)" + returning,
          rows=[("50", "4", "restock", "8"), ("4", "5", "restock", "10")], tag="MERGE 2", **fields)
    check("SELECT nextval('merge_default_unused') AS n", rows=[("1",)], names=("n",), types=(20,), tag="SELECT 1")

    for clause, state in (
        ("INSERT VALUES (10)", "428C9"),
        ("INSERT (twice) VALUES (10)", "428C9"),
        ("INSERT (qty,qty) VALUES (1,2)", "42701"),
        ("INSERT (missing) VALUES (1)", "42703"),
        ("INSERT (qty,label) VALUES (1)", "42601"),
        ("INSERT VALUES (DEFAULT,DEFAULT,DEFAULT,DEFAULT,DEFAULT)", "42601"),
        ("INSERT VALUES ()", "42601"),
        ("INSERT () VALUES (1)", "42601"),
        ("INSERT (qty) DEFAULT VALUES", "42601"),
        ("INSERT OVERRIDING USER VALUE DEFAULT VALUES", "42601"),
        ("INSERT (qty) OVERRIDING USER VALUES (1)", "42601"),
        ("INSERT (qty) VALUES (1),(2)", "42601"),
        ("INSERT OVERRIDING USER VALUE VALUES ('bad')", "22P02"),
    ):
        check(prefix + clause, state=state)
    check(prefix.replace("ON false", "ON true") + "INSERT (id) VALUES (1)", state="428C9")
    check("CREATE TABLE merge_default_check(n int DEFAULT 0 CHECK(n>0))", tag="CREATE TABLE")
    check(prefix.replace(table, "merge_default_check") + "INSERT DEFAULT VALUES", state="23514")
    check(prefix.replace(table, "merge_default_check") + "INSERT (n,n) VALUES (1,2)", state="42701")

    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_default_save", tag="SAVEPOINT", ready=b"T")
    check(f"MERGE INTO {table} AS t USING (VALUES (1,1,42),(60,60,25),(61,50,7)) AS s(k,dest,v) ON t.id=s.k "
          "WHEN MATCHED THEN UPDATE SET qty=s.v "
          "WHEN NOT MATCHED THEN INSERT OVERRIDING SYSTEM VALUE VALUES (s.dest,s.v)", state="23505", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_default_save", tag="ROLLBACK", ready=b"T")
    check("COMMIT", tag="COMMIT")
    check(f"SELECT id,qty,label,twice FROM {table} ORDER BY id", tag="SELECT 5", **fields,
          rows=[("1", "11", "restock", "22"), ("2", "7", None, "14"), ("3", "7", "restock", "14"),
                ("4", "5", "restock", "10"), ("50", "4", "restock", "8")])

    statement = prefix + "INSERT VALUES (DEFAULT,$1::int) RETURNING t.id,t.qty"
    name = b"merge_default_binary\0"
    sync = client.typed(b"S")
    parameter_types = struct.pack("!HI", 1, 23)
    parse = client.typed(b"P", name + statement.encode() + b"\0" + parameter_types)
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameter_types, described
    oid = int(client.data_row_values(client.simple_query(sock, f"SELECT '{table}'::regclass::oid"))[0][0])
    assert client.row_description_fields(described) == [
        (b"id", oid, 1, 20, 8, -1, 0), (b"qty", oid, 2, 23, 4, -1, 0)], described
    arguments = struct.pack("!HHHiiHH", 1, 1, 1, 4, 21, 1, 1)
    sock.sendall(client.typed(b"B", b"\0" + name + arguments) + client.typed(b"D", b"P\0") +
                 client.typed(b"E", b"\0" + bytes(4)) + sync)
    executed = client.read_until_ready(sock)
    assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
    assert client.row_description_fields(executed) == [
        (b"id", oid, 1, 20, 8, -1, 1), (b"qty", oid, 2, 23, 4, -1, 1)], executed
    assert client.data_row_values(executed) == [[struct.pack("!q", 5), struct.pack("!i", 21)]], executed
    assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed

    check("CREATE ROLE merge_default_reader", tag="CREATE ROLE")
    check(f"GRANT SELECT ON {table} TO merge_default_reader", tag="GRANT")
    check("SET ROLE merge_default_reader", tag="SET")
    check(prefix.replace("ON false", "ON true") + "INSERT DEFAULT VALUES", state="42501")
    check("RESET ROLE", tag="RESET")
    check(f"GRANT INSERT(qty) ON {table} TO merge_default_reader", tag="GRANT")
    check("SET ROLE merge_default_reader", tag="SET")
    check(prefix + "INSERT DEFAULT VALUES" + returning,
          rows=[("6", "7", "restock", "14")], tag="MERGE 1", **fields)
    check(prefix + "INSERT (qty) VALUES (8)" + returning,
          rows=[("7", "8", "restock", "16")], tag="MERGE 1", **fields)
    check(prefix + "INSERT VALUES (DEFAULT,9)", state="42501")
    check("RESET ROLE", tag="RESET")

    check("CREATE TABLE merge_default_by_default(id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, n int DEFAULT 4)",
          tag="CREATE TABLE")
    other = prefix.replace(table, "merge_default_by_default")
    check(other + "INSERT VALUES (20)", tag="MERGE 1")
    check(other + "INSERT OVERRIDING USER VALUE VALUES (30)", tag="MERGE 1")
    check("SELECT id,n FROM merge_default_by_default ORDER BY id", names=("id", "n"), types=(23, 23), tag="SELECT 2",
          rows=[("1", "4"), ("20", "4")])


def check_update_defaults(runner, client, sock):
    check = checked_queries(runner, client, sock)
    table = "merge_reset_target"
    check(f"CREATE TABLE {table}(id int PRIMARY KEY, serial_no bigint GENERATED ALWAYS AS IDENTITY, "
          "qty int DEFAULT 7, previous_qty int, label text, "
          "twice int GENERATED ALWAYS AS (qty*2) STORED)", tag="CREATE TABLE")
    check(f"INSERT INTO {table}(id,qty,label) VALUES(1,11,''),(2,22,'NULL'),(3,33,'skip')",
          tag="INSERT 0 3")
    prefix = f"MERGE INTO {table} AS t USING (VALUES (1)) AS s(k) ON t.id=s.k "
    matched = prefix + "WHEN MATCHED THEN UPDATE SET "
    check(prefix + "WHEN MATCHED THEN UPDATE SET qty=(DEFAULT),previous_qty=t.qty,label=DEFAULT,twice=DEFAULT "
          "WHEN NOT MATCHED BY SOURCE AND t.id=2 THEN UPDATE SET qty=DEFAULT,previous_qty=t.qty "
          "RETURNING WITH (OLD AS prior, NEW AS fresh) t.id,prior.qty AS before,fresh.qty AS after,"
          "t.previous_qty,t.label,t.twice",
          rows=[("1", "11", "7", "11", None, "14"), ("2", "22", "7", "22", "NULL", "14")],
          names=("id", "before", "after", "previous_qty", "label", "twice"),
          types=(23, 23, 23, 23, 25, 23), tag="MERGE 2")
    check(matched + "twice=DEFAULT RETURNING t.twice", rows=[("14",)], names=("twice",),
          types=(23,), tag="MERGE 1")
    check(matched + "serial_no=DEFAULT RETURNING old.serial_no AS before,new.serial_no AS after",
          rows=[("1", "4")], names=("before", "after"), types=(20, 20), tag="MERGE 1")
    for assignment, code in (("twice=8", "428C9"), ("serial_no=20", "428C9"),
                             ("qty=DEFAULT,qty=7", "42601"), ("missing=DEFAULT", "42703"),
                             ("qty=DEFAULT+1", "42601"), ("qty=coalesce(DEFAULT,1)", "42601")):
        check(matched.replace("ON t.id=s.k", "ON false") + assignment, state=code)

    check("CREATE SCHEMA merge_reset_schema", tag="CREATE SCHEMA")
    check('CREATE TABLE merge_reset_schema."Stock"(id int PRIMARY KEY, '
          '"Serial" int GENERATED BY DEFAULT AS IDENTITY, "Default" text DEFAULT \'\')',
          tag="CREATE TABLE")
    check('INSERT INTO merge_reset_schema."Stock" VALUES(1,50,NULL)', tag="INSERT 0 1")
    qualified = matched.replace(table, 'merge_reset_schema."Stock"')
    check(qualified + '"Serial"=DEFAULT,"Default"=DEFAULT RETURNING t."Serial",t."Default"',
          rows=[("1", "")], names=("Serial", "Default"), types=(23, 25), tag="MERGE 1")
    check(qualified + '"Serial"=99 RETURNING t."Serial"',
          rows=[("99",)], names=("Serial",), types=(23,), tag="MERGE 1")

    check("CREATE SEQUENCE merge_reset_sequence START WITH 50", tag="CREATE SEQUENCE")
    check("CREATE TABLE merge_reset_repeat(k int,a bigint DEFAULT nextval('merge_reset_sequence'),"
          "b bigint DEFAULT nextval('merge_reset_sequence'))", tag="CREATE TABLE")
    check("INSERT INTO merge_reset_repeat VALUES (1,0,0),(1,0,0),(2,0,0)", tag="INSERT 0 3")
    sequence_merge = "MERGE INTO merge_reset_repeat t USING (VALUES (1)) s(k) ON t.k=s.k "
    check(sequence_merge + "WHEN MATCHED AND false THEN UPDATE SET b=DEFAULT,a=DEFAULT",
          tag="MERGE 0")
    check(sequence_merge + "WHEN MATCHED THEN UPDATE SET b=DEFAULT,a=DEFAULT RETURNING t.a,t.b",
          rows=[("50", "51"), ("52", "53")], names=("a", "b"), types=(20, 20), tag="MERGE 2")
    check(sequence_merge.replace("VALUES (1)", "VALUES (2)") +
          "WHEN MATCHED THEN UPDATE SET b=nextval('merge_reset_sequence'),a=DEFAULT RETURNING t.a,t.b",
          rows=[("54", "55")], names=("a", "b"), types=(20, 20), tag="MERGE 1")

    check("CREATE DOMAIN merge_reset_quantity AS int DEFAULT 5 CHECK(VALUE>0)", tag="CREATE DOMAIN")
    check("CREATE TABLE merge_reset_domain(id int PRIMARY KEY,n merge_reset_quantity)", tag="CREATE TABLE")
    check("INSERT INTO merge_reset_domain VALUES(1,20)", tag="INSERT 0 1")
    check("ALTER DOMAIN merge_reset_quantity SET DEFAULT 8", tag="ALTER DOMAIN")
    check(matched.replace(table, "merge_reset_domain") + "n=DEFAULT RETURNING t.n::int AS n",
          rows=[("8",)], names=("n",), types=(23,), tag="MERGE 1")

    check("CREATE DOMAIN merge_reset_list AS int[] DEFAULT ARRAY[2,4] CHECK(cardinality(VALUE)=2)",
          tag="CREATE DOMAIN")
    check("CREATE TABLE merge_reset_array(id int PRIMARY KEY,n merge_reset_list)", tag="CREATE TABLE")
    check("INSERT INTO merge_reset_array VALUES(1,ARRAY[5,6])", tag="INSERT 0 1")
    check(matched.replace(table, "merge_reset_array") + "n=DEFAULT RETURNING t.n::int[] AS n",
          rows=[("{2,4}",)], names=("n",), types=(1007,), tag="MERGE 1")

    check("CREATE SEQUENCE merge_reset_exhausted START WITH 2 MAXVALUE 2", tag="CREATE SEQUENCE")
    check("CREATE TABLE merge_reset_error(id int PRIMARY KEY,n bigint DEFAULT nextval('merge_reset_exhausted'))",
          tag="CREATE TABLE")
    check("INSERT INTO merge_reset_error VALUES(1,10),(2,20)", tag="INSERT 0 2")
    sequence_error = matched.replace(table, "merge_reset_error").replace("VALUES (1)", "VALUES (1),(2)")
    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_reset_exception", tag="SAVEPOINT", ready=b"T")
    check(sequence_error + "n=DEFAULT", state="2200H", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_reset_exception", tag="ROLLBACK", ready=b"T")
    check("SELECT id,n FROM merge_reset_error", rows=[("1", "10"), ("2", "20")],
          names=("id", "n"), types=(23, 20), tag="SELECT 2", ready=b"T")
    check("COMMIT", tag="COMMIT")
    check(sequence_error + "n=90", tag="MERGE 2")

    check("CREATE TABLE merge_reset_check(id int PRIMARY KEY,qty int DEFAULT 0 CHECK(qty>0),"
          "label text DEFAULT '')", tag="CREATE TABLE")
    check("INSERT INTO merge_reset_check VALUES(1,10,'old'),(2,20,'other')", tag="INSERT 0 2")
    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_reset_guard", tag="SAVEPOINT", ready=b"T")
    check("MERGE INTO merge_reset_check t USING (VALUES (1),(2),(4)) s(k) ON t.id=s.k "
          "WHEN MATCHED AND t.id=1 THEN UPDATE SET label=DEFAULT "
          "WHEN MATCHED THEN UPDATE SET qty=DEFAULT "
          "WHEN NOT MATCHED THEN INSERT (id,qty) VALUES(s.k,10)", state="23514", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_reset_guard", tag="ROLLBACK", ready=b"T")
    check("SELECT id,qty,label FROM merge_reset_check", rows=[("1", "10", "old"), ("2", "20", "other")],
          names=("id", "qty", "label"), types=(23, 23, 25), tag="SELECT 2", ready=b"T")
    check("COMMIT", tag="COMMIT")

    check("CREATE ROLE merge_reset_writer", tag="CREATE ROLE")
    check(f"GRANT SELECT ON {table} TO merge_reset_writer", tag="GRANT")
    check(f"GRANT UPDATE(qty) ON {table} TO merge_reset_writer", tag="GRANT")
    check("SET ROLE merge_reset_writer", tag="SET")
    check(matched + "qty=DEFAULT", tag="MERGE 1")
    check(prefix + "WHEN MATCHED THEN UPDATE SET qty=DEFAULT "
          "WHEN NOT MATCHED BY SOURCE AND false THEN UPDATE SET label=DEFAULT", state="42501")
    check("RESET ROLE", tag="RESET")

    sql = matched.replace("VALUES (1)", "VALUES ($1::int)") + "qty=DEFAULT,label=DEFAULT RETURNING t.id,t.qty,t.label"
    name = b"merge_reset_binary\0"
    sync = client.typed(b"S")
    parameter_types = struct.pack("!HI", 1, 23)
    parse = client.typed(b"P", name + sql.encode() + b"\0" + parameter_types)
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameter_types, described
    oid = int(client.data_row_values(client.simple_query(sock, f"SELECT '{table}'::regclass::oid"))[0][0])
    fields = [(b"id", oid, 1, 23, 4, -1), (b"qty", oid, 3, 23, 4, -1), (b"label", oid, 5, 25, -1, -1)]
    assert client.row_description_fields(described) == [(*field, 0) for field in fields], described
    arguments = struct.pack("!HHHiiHH", 1, 1, 1, 4, 2, 1, 1)
    sock.sendall(client.typed(b"B", b"\0" + name + arguments) + client.typed(b"D", b"P\0") +
                 client.typed(b"E", b"\0" + bytes(4)) + sync)
    executed = client.read_until_ready(sock)
    assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
    assert client.row_description_fields(executed) == [(*field, 1) for field in fields], executed
    assert client.data_row_values(executed) == [[struct.pack("!i", 2), struct.pack("!i", 7), None]], executed
    assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed
    check(f"SELECT id,qty,label FROM {table}", rows=[("1", "7", None), ("2", "7", None), ("3", "33", "skip")],
          names=("id", "qty", "label"), types=(23, 23, 25), tag="SELECT 3")


def check_row_assignments(runner, client, sock):
    check = checked_queries(runner, client, sock)
    table = "merge_pair"
    check(f"CREATE TABLE {table}(id int PRIMARY KEY,a bigint DEFAULT 8,b bigint,"
          "marker text DEFAULT '',saved bigint,calc bigint GENERATED ALWAYS AS (a*10+b) STORED)",
          tag="CREATE TABLE")
    check(f"INSERT INTO {table}(id,a,b,marker) VALUES(1,11,21,'one'),(2,12,22,'two'),(3,13,23,'three')",
          tag="INSERT 0 3")
    prefix = f"MERGE INTO {table} t USING (VALUES (1,3::bigint)) s(k,n) ON t.id=s.k "
    update = prefix + "WHEN MATCHED THEN UPDATE SET "
    check(update + "(a,b)=((t.b,t.a+s.n)), (marker)=ROW('default'), saved=t.a "
          "WHEN NOT MATCHED BY SOURCE AND t.id=2 THEN UPDATE SET (b,a,marker,calc)=ROW(t.a,DEFAULT,(DEFAULT),DEFAULT) "
          "RETURNING t.id,old.a AS before,t.a,t.b,t.marker,t.saved,t.calc",
          rows=[("1", "11", "21", "14", "default", "11", "224"),
                ("2", "12", "8", "12", "", None, "92")],
          names=("id", "before", "a", "b", "marker", "saved", "calc"),
          types=(23, 20, 20, 20, 25, 20, 20), tag="MERGE 2")
    check(update + "(a,b)=ROW(DEFAULT,NULL) RETURNING t.a,t.b,t.calc",
          rows=[("8", None, None)], names=("a", "b", "calc"), types=(20, 20, 20), tag="MERGE 1")

    for assignments, state in (("(a,b)=ROW(1)", "42601"), ("(a,b)=(1,2,3)", "42601"),
                               ("(a,b)=(1,2), a=3", "42601"), ("(a,a)=(1,2)", "42601"),
                               ("(a,missing)=(1,2)", "42703"), ("(a,b)=(7)", "0A000"),
                               ("(a,b)=(coalesce(DEFAULT,7),2)", "42601"), ("(a,b)=(DEFAULT+1,2)", "42601"),
                               ("(a,calc)=ROW(1,2)", "428C9"), ("(a,b,)=(1,2)", "42601")):
        check(update.replace("ON t.id=s.k", "ON false") + assignments, state=state)
    check(f"SELECT a,b FROM {table} WHERE id=1", rows=[("8", None)],
          names=("a", "b"), types=(20, 20), tag="SELECT 1")

    check("CREATE SEQUENCE merge_pair_order START WITH 40", tag="CREATE SEQUENCE")
    check(update + "(b,a)=ROW(nextval('merge_pair_order'),nextval('merge_pair_order')) "
          "RETURNING t.a,t.b",
          rows=[("40", "41")], names=("a", "b"), types=(20, 20), tag="MERGE 1")
    check(update + "b=nextval('merge_pair_order'),a=nextval('merge_pair_order') RETURNING t.a,t.b",
          rows=[("42", "43")], names=("a", "b"), types=(20, 20), tag="MERGE 1")

    check("CREATE TABLE merge_pair_unique(id int PRIMARY KEY,a int,b int UNIQUE)", tag="CREATE TABLE")
    check("INSERT INTO merge_pair_unique VALUES(1,10,10),(2,20,20),(3,30,30)", tag="INSERT 0 3")
    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_pair_save", tag="SAVEPOINT", ready=b"T")
    check("MERGE INTO merge_pair_unique t USING (VALUES(1,11),(2,30)) s(k,v) ON t.id=s.k "
          "WHEN MATCHED THEN UPDATE SET (a,b)=(s.v+1,s.v)", state="23505", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_pair_save", tag="ROLLBACK", ready=b"T")
    check("SELECT id,a,b FROM merge_pair_unique", rows=[("1", "10", "10"), ("2", "20", "20"), ("3", "30", "30")],
          names=("id", "a", "b"), types=(23, 23, 23), tag="SELECT 3", ready=b"T")
    check("COMMIT", tag="COMMIT")

    check("CREATE ROLE merge_pair_writer", tag="CREATE ROLE")
    check(f"GRANT SELECT ON {table} TO merge_pair_writer", tag="GRANT")
    check(f"GRANT UPDATE(a) ON {table} TO merge_pair_writer", tag="GRANT")
    check("SET ROLE merge_pair_writer", tag="SET")
    check(update + "(a)=ROW(2)", tag="MERGE 1")
    check(update.replace("ON t.id=s.k", "ON false") + "(a,b)=ROW(3,4)", state="42501")
    check("RESET ROLE", tag="RESET")

    sql = update.replace("3::bigint", "$1::bigint") + "(a,b,marker)=ROW(s.n,t.a,NULL) RETURNING t.a,t.b,t.marker"
    name = b"merge_pair_binary\0"
    sync = client.typed(b"S")
    parameter_types = struct.pack("!HI", 1, 20)
    parse = client.typed(b"P", name + sql.encode() + b"\0" + parameter_types)
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameter_types, described
    oid = int(client.data_row_values(client.simple_query(sock, f"SELECT '{table}'::regclass::oid"))[0][0])
    fields = [(b"a", oid, 2, 20, 8, -1), (b"b", oid, 3, 20, 8, -1), (b"marker", oid, 4, 25, -1, -1)]
    assert client.row_description_fields(described) == [(*field, 0) for field in fields], described
    number = 9007199254740993
    arguments = struct.pack("!HHHiqHH", 1, 1, 1, 8, number, 1, 1)
    # Leave the generated expression inside its exact signed bigint range.
    sock.sendall(client.typed(b"B", b"\0" + name + arguments) + client.typed(b"D", b"P\0") +
                 client.typed(b"E", b"\0" + bytes(4)) + sync)
    executed = client.read_until_ready(sock)
    assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
    assert client.row_description_fields(executed) == [(*field, 1) for field in fields], executed
    assert client.data_row_values(executed) == [[struct.pack("!q", number), struct.pack("!q", 2), None]], executed
    assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed


def check_query_assignments(runner, client, sock):
    check = checked_queries(runner, client, sock)
    table = "merge_query_assignment"
    lookup = "merge_query_lookup"
    check(f"CREATE TABLE {table}(id int PRIMARY KEY,a bigint DEFAULT 7,b text,prior bigint)", tag="CREATE TABLE")
    check(f"INSERT INTO {table} VALUES(1,11,'one',NULL),(2,22,'two',NULL),(3,33,'three',NULL)", tag="INSERT 0 3")
    check(f"CREATE TABLE {lookup}(id int,x bigint,label text)", tag="CREATE TABLE")
    check(f"INSERT INTO {lookup} VALUES(1,101,''),(2,202,'NULL'),(4,4,'a'),(4,5,'b')", tag="INSERT 0 4")
    check(f"MERGE INTO {table} t USING {lookup} s ON t.id=s.id "
          "WHEN MATCHED AND t.id=1 THEN UPDATE SET (a,b)=(SELECT t.a,s.label) RETURNING t.a,t.b",
          rows=[("11","")], names=("a","b"), types=(20,25), tag="MERGE 1")
    prefix = f"MERGE INTO {table} t USING (VALUES (1,3),(2,4)) s(k,n) ON t.id=s.k "
    update = prefix + "WHEN MATCHED THEN UPDATE SET "
    fields = dict(names=("id","a","b","prior"), types=(23,20,25,20))
    select = f"SELECT id,a,b,prior FROM {table}"
    check(update + f"(a,b)=(SELECT l.x+s.n,l.label FROM {lookup} l WHERE l.id=t.id),prior=t.a "
          "RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","104","","11"),("2","206","NULL","22")], tag="MERGE 2", **fields)
    check(prefix + "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET (a,b)=(SELECT t.a+1,t.b||'!') "
          "RETURNING t.id,t.a,t.b,t.prior",
          rows=[("3","34","three!",None)], tag="MERGE 1", **fields)
    check(update + f"(a,b)=(SELECT x.a,x.b FROM {table} x WHERE x.id=3-t.id) RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","206","NULL","11"),("2","104","","22")], tag="MERGE 2", **fields)
    check(update + f"(a,b)=(SELECT x,label FROM {lookup} WHERE id=-1),prior=(SELECT t.a) "
          "RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1",None,None,"206"),("2",None,None,"104")], tag="MERGE 2", **fields)
    check(update + "(a,b)=(VALUES(9,'row')),prior=DEFAULT RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","9","row",None),("2","9","row",None)], tag="MERGE 2", **fields)
    check(update + "(a,b)=(WITH supplies AS (SELECT 15 AS amount) SELECT amount,'with' FROM supplies) "
          "RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","15","with",None),("2","15","with",None)], tag="MERGE 2", **fields)
    check(update + "(a,b)=(SELECT '16'::bigint,'text input') RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","16","text input",None),("2","16","text input",None)], tag="MERGE 2", **fields)
    check(update + "a=(SELECT t.a+s.n),b=(SELECT 'two queries') RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","19","two queries",None),("2","20","two queries",None)], tag="MERGE 2", **fields)

    check("CREATE TABLE merge_query_types(id int PRIMARY KEY,n int,offered date)", tag="CREATE TABLE")
    check("INSERT INTO merge_query_types VALUES(1,1,NULL)", tag="INSERT 0 1")
    typed = update.replace(table, "merge_query_types")
    check(typed + "(n,offered)=(SELECT 42::bigint,DATE '2026-11-28') RETURNING t.n,t.offered",
          rows=[("42","2026-11-28")], names=("n","offered"), types=(23,1082), tag="MERGE 1")
    check(typed + "n=(SELECT 2147483648::bigint)", state="22003")
    check("SELECT n FROM merge_query_types", rows=[("42",)], names=("n",), types=(23,), tag="SELECT 1")

    check("CREATE SEQUENCE merge_query_next START WITH 50", tag="CREATE SEQUENCE")
    check(prefix + "WHEN MATCHED AND false THEN UPDATE SET (a,b)=(SELECT nextval('merge_query_next'),'skip')",
          tag="MERGE 0")
    check(update + "(a,b)=(SELECT nextval('merge_query_next'),'once') RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","50","once",None),("2","50","once",None)], tag="MERGE 2", **fields)
    check(update + "(a,b)=(SELECT t.a+s.n, CASE WHEN nextval('merge_query_next')>0 THEN 'seen' ELSE 'bad' END) "
          "RETURNING t.id,t.a,t.b,t.prior",
          rows=[("1","53","seen",None),("2","54","seen",None)], tag="MERGE 2", **fields)
    check("SELECT currval('merge_query_next') AS value", rows=[("52",)],
          names=("value",), types=(20,), tag="SELECT 1")

    for expression, code in (("(a,b)=(SELECT 1)", "42601"), ("a=(SELECT 1,2)", "42601"),
                             ("(a,b)=(SELECT 1,'x'),a=1", "42601"), ("(a,b)=(SELECT no_such_column,'x')", "42703"),
                             ("(a,b)=(SELECT '16','x')", "42804"),
                             ("(a,b)=(SELECT 'not an integer'::bigint,'x')", "22P02"),
                             ("(a,b)=(SELECT DEFAULT,'x')", "42601")):
        check(update.replace("ON t.id=s.k","ON false") + expression, state=code)
    check(prefix + "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET (a,b)=(SELECT s.n,t.b)", state="42P01")
    check(update + "(a,b)=(SELECT 1,'bad'", state="42601")

    check("BEGIN", tag="BEGIN", ready=b"T")
    check("SAVEPOINT merge_query_guard", tag="SAVEPOINT", ready=b"T")
    check(update + f"(a,b)=(SELECT x,label FROM {lookup} WHERE id=s.n)",
          state="21000", ready=b"E")
    check("ROLLBACK TO SAVEPOINT merge_query_guard", tag="ROLLBACK", ready=b"T")
    check(select, rows=[("1","53","seen",None),("2","54","seen",None),("3","34","three!",None)],
          tag="SELECT 3", ready=b"T", **fields)
    check("COMMIT", tag="COMMIT")

    check("CREATE ROLE merge_query_writer", tag="CREATE ROLE")
    check(f"GRANT SELECT ON {table} TO merge_query_writer", tag="GRANT")
    check(f"GRANT UPDATE(a,b) ON {table} TO merge_query_writer", tag="GRANT")
    check("SET ROLE merge_query_writer", tag="SET")
    check(update.replace("ON t.id=s.k","ON false") +
          f"(a,b)=(SELECT x,label FROM {lookup} WHERE id=t.id)", state="42501")
    check("RESET ROLE", tag="RESET")
    check(f"GRANT SELECT(x,label,id) ON {lookup} TO merge_query_writer", tag="GRANT")
    check("SET ROLE merge_query_writer", tag="SET")
    check(update + f"(a,b)=(SELECT x,label FROM {lookup} WHERE id=t.id)", tag="MERGE 2")
    check("RESET ROLE", tag="RESET")

    statement = (update.replace("VALUES (1,3),(2,4)", "VALUES (1,3)") +
                 "(a,b)=(SELECT t.a+$1::bigint, NULL::text) RETURNING t.a,t.b")
    name = b"merge_query_binary\0"
    sync = client.typed(b"S")
    parameter_types = struct.pack("!HI", 1, 20)
    parse = client.typed(b"P", name + statement.encode() + b"\0" + parameter_types)
    sock.sendall(parse + client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameter_types, described
    oid = int(client.data_row_values(client.simple_query(sock, f"SELECT '{table}'::regclass::oid"))[0][0])
    fields = [(b"a", oid, 2, 20, 8, -1), (b"b", oid, 3, 25, -1, -1)]
    assert client.row_description_fields(described) == [(*field, 0) for field in fields], described
    delta = 9007199254740993
    args = struct.pack("!HHHiqHH", 1, 1, 1, 8, delta, 1, 1)
    sock.sendall(client.typed(b"B", b"\0" + name + args) + client.typed(b"D", b"P\0") +
                 client.typed(b"E", b"\0" + bytes(4)) + sync)
    executed = client.read_until_ready(sock)
    assert [kind for kind, _ in executed] == [b"2", b"T", b"D", b"C", b"Z"], executed
    assert client.row_description_fields(executed) == [(*field, 1) for field in fields], executed
    assert client.data_row_values(executed) == [[struct.pack("!q", delta+101), None]], executed
    assert executed[-2:] == [(b"C", b"MERGE 1\0"), (b"Z", b"I")], executed


def wait_for_merge_row_lock(runner, client, writer, waiter, table, reference_pid):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        assert not select.select([waiter], [], [], 0)[0], "MERGE sent a result before the writer released its lock"
        if reference_pid is not None:
            frames = client.simple_query(writer, f"SELECT pg_backend_pid()=ANY(pg_blocking_pids({reference_pid}))")
            if client.data_row_values(frames) == [[b"t"]]:
                return
        else:
            frames = client.simple_query(writer, "SELECT * FROM pg_locks")
            locks, state, _, _, _ = runner.decode_wire_result(frames)
            assert state is None, frames
            resource = f"info\x1f{table}:"
            waiting = any(row[1] == "info" and row[3:] == ["wait", "f"] for row in locks)
            holding = any(row[2].startswith(resource) and row[3:] == ["exclusive", "t"] for row in locks)
            if waiting and holding:
                return
        sleep(0.005)
    raise AssertionError("MERGE did not wait for the writer's target-row lock")


def check_concurrent_actions(runner, client, writer, waiter, *, reference=False):
    write = checked_queries(runner, client, writer)
    wait = checked_queries(runner, client, waiter)
    table = "merge_lock_target"
    write(f"CREATE TABLE {table}(id int PRIMARY KEY,n int,rev int DEFAULT 4)", tag="CREATE TABLE")
    write(f"INSERT INTO {table}(id,n) VALUES " + ",".join(f"({i},10)" for i in range(1, 11)),
          tag="INSERT 0 10")
    wait("SET lock_timeout=8000", tag="SET")
    pid = int(client.data_row_values(client.simple_query(waiter, "SELECT pg_backend_pid()"))[0][0]) if reference else None

    def wait_for_row_lock():
        wait_for_merge_row_lock(runner, client, writer, waiter, table, pid)

    names = ("action", "id", "before", "after")
    types = (25, 23, 23, 23)
    suffix = " RETURNING merge_action() AS action,t.id,old.n AS before,new.n AS after"

    def overlap(key, operation, branches, expected, *, isolation="READ COMMITTED",
                release="COMMIT", error=None, source_key=None, final=()):
        wait(f"BEGIN ISOLATION LEVEL {isolation}", tag="BEGIN", ready=b"T")
        if isolation != "READ COMMITTED":
            wait(f"SELECT n FROM {table} WHERE id={key}", tag="SELECT 1",
                 rows=[("10",)], names=("n",), types=(23,), ready=b"T")
        write("BEGIN", tag="BEGIN", ready=b"T")
        write(operation, tag="DELETE 1" if operation.startswith("DELETE") else "UPDATE 1", ready=b"T")
        source = key if source_key is None else source_key
        sql = f"MERGE INTO {table} t USING (VALUES({source},3)) s(k,d) ON t.id=s.k {branches}" + suffix
        waiter.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        wait_for_row_lock()
        write(release, tag=release)
        frames = client.read_until_ready(waiter)
        rows, state, detail, labels, tag, oids = runner.decode_wire_result(frames, include_types=True)
        want = [tuple(str(cell) if cell is not None else None for cell in row) for row in expected]
        assert sorted(map(tuple, rows), key=repr) == sorted(want, key=repr), (sql, rows, want)
        if error:
            assert (state, tag, [kind for kind, _ in frames], frames[-1]) == (
                error, None, [b"E", b"Z"], (b"Z", b"E")), (sql, detail, frames)
            wait("ROLLBACK", tag="ROLLBACK")
        else:
            assert (state, tag, labels, oids, frames[-1]) == (
                None, f"MERGE {len(expected)}", list(names), list(types), (b"Z", b"T")), (sql, detail, frames)
            assert [kind for kind, _ in frames] == [b"T", *([b"D"] * len(expected)), b"C", b"Z"]
            wait("COMMIT", tag="COMMIT")
        write(f"SELECT id,n,rev FROM {table} WHERE id IN ({key},{100+key})",
              rows=[tuple(map(str, row)) for row in final], names=("id","n","rev"), types=(23,23,23),
              tag=f"SELECT {len(final)}")

    overlap(1, f"UPDATE {table} SET n=20 WHERE id=1",
            "WHEN MATCHED AND t.n>=20 THEN UPDATE SET (n,rev)=(SELECT t.n+s.d,t.n) "
            "WHEN MATCHED THEN UPDATE SET n=-1",
            [("UPDATE",1,20,23)], final=[(1,23,20)])
    overlap(2, f"UPDATE {table} SET n=20 WHERE id=2",
            "WHEN MATCHED AND t.n>=20 THEN DELETE WHEN MATCHED THEN UPDATE SET n=-1",
            [("DELETE",2,20,None)])
    overlap(3, f"UPDATE {table} SET n=20 WHERE id=3",
            "WHEN MATCHED AND t.n>=20 THEN UPDATE SET n=t.n+s.d,rev=DEFAULT WHEN MATCHED THEN DELETE",
            [("UPDATE",3,20,23)], final=[(3,23,4)])
    overlap(4, f"UPDATE {table} SET id=104,n=20 WHERE id=4",
            "WHEN MATCHED THEN UPDATE SET n=-1 "
            "WHEN NOT MATCHED BY SOURCE AND t.id=104 THEN UPDATE SET n=t.n+100 "
            "WHEN NOT MATCHED BY TARGET THEN INSERT (id,n) VALUES(s.k,s.d)",
            [("UPDATE",104,20,120),("INSERT",4,None,3)], final=[(4,3,4),(104,120,4)])
    overlap(5, f"DELETE FROM {table} WHERE id=5", "WHEN MATCHED THEN DELETE "
            "WHEN NOT MATCHED BY TARGET THEN INSERT(id,n) VALUES(s.k,s.d)",
            [("INSERT",5,None,3)], final=[(5,3,4)])
    overlap(6, f"UPDATE {table} SET n=20 WHERE id=6",
            "WHEN MATCHED AND t.n>=20 THEN DO NOTHING WHEN MATCHED THEN UPDATE SET n=t.n+s.d",
            [], final=[(6,20,4)])
    overlap(7, f"UPDATE {table} SET n=20 WHERE id=7",
            "WHEN MATCHED THEN UPDATE SET n=t.n+s.d",
            [("UPDATE",7,10,13)], release="ROLLBACK", final=[(7,13,4)])
    overlap(8, f"UPDATE {table} SET n=20 WHERE id=8",
            "WHEN MATCHED THEN UPDATE SET n=t.n+s.d",
            [], isolation="REPEATABLE READ", error="40001", final=[(8,20,4)])
    overlap(9, f"UPDATE {table} SET id=109,n=20 WHERE id=9",
            "WHEN MATCHED THEN UPDATE SET n=-1 "
            "WHEN NOT MATCHED BY SOURCE AND t.id IN (9,109) THEN UPDATE SET n=t.n+100",
            [("UPDATE",109,20,120)], source_key=109, final=[(109,120,4)])

    wait("BEGIN", tag="BEGIN", ready=b"T")
    wait("SAVEPOINT before_merge", tag="SAVEPOINT", ready=b"T")
    sql = (f"MERGE INTO {table} t USING (VALUES(10,$1::int)) s(k,d) ON t.id=s.k "
           "WHEN MATCHED THEN UPDATE SET n=t.n+s.d RETURNING old.n AS before,new.n AS after")
    name = b"merge_after_row_lock\0"
    sync = client.typed(b"S")
    types = struct.pack("!HI", 1, 23)
    waiter.sendall(client.typed(b"P", name + sql.encode() + b"\0" + types) +
                   client.typed(b"D", b"S" + name) + sync)
    described = client.read_until_ready(waiter)
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == types and described[-1] == (b"Z", b"T"), described
    oid = int(client.data_row_values(client.simple_query(writer, f"SELECT '{table}'::regclass::oid"))[0][0])
    fields = [(b"before",oid,2,23,4,-1), (b"after",oid,2,23,4,-1)]
    assert client.row_description_fields(described) == [(*field,0) for field in fields], described

    args = struct.pack("!HHHiiHH", 1, 1, 1, 4, 7, 1, 1)
    waiter.sendall(client.typed(b"B", b"\0" + name + args) + client.typed(b"D", b"P\0") + sync)
    bound = client.read_until_ready(waiter)
    assert [kind for kind, _ in bound] == [b"2", b"T", b"Z"], bound
    assert client.row_description_fields(bound) == [(*field,1) for field in fields], bound
    write("BEGIN", tag="BEGIN", ready=b"T")
    write(f"UPDATE {table} SET n=20 WHERE id=10", tag="UPDATE 1", ready=b"T")
    waiter.sendall(client.typed(b"E", b"\0" + bytes(4)) + sync)
    wait_for_row_lock()
    write("COMMIT", tag="COMMIT")
    executed = client.read_until_ready(waiter)
    assert [kind for kind, _ in executed] == [b"D", b"C", b"Z"], executed
    assert client.data_row_values(executed) == [[struct.pack("!i",20),struct.pack("!i",27)]], executed
    assert executed[-2:] == [(b"C",b"MERGE 1\0"),(b"Z",b"T")], executed
    wait("ROLLBACK TO SAVEPOINT before_merge", tag="ROLLBACK", ready=b"T")
    wait("COMMIT", tag="COMMIT")
    write(f"SELECT n FROM {table} WHERE id=10", rows=[("20",)], names=("n",), types=(23,), tag="SELECT 1")

    write("CREATE TABLE merge_lock_source(k int PRIMARY KEY,d int)", tag="CREATE TABLE")
    write("INSERT INTO merge_lock_source VALUES(11,3)", tag="INSERT 0 1")
    write(f"INSERT INTO {table}(id,n) VALUES(11,10)", tag="INSERT 0 1")
    write("BEGIN", tag="BEGIN", ready=b"T")
    write(f"UPDATE {table} SET n=20 WHERE id=11", tag="UPDATE 1", ready=b"T")
    write("UPDATE merge_lock_source SET d=70 WHERE k=11", tag="UPDATE 1", ready=b"T")
    query = (f"MERGE INTO {table} t USING merge_lock_source s ON t.id=s.k "
             "WHEN MATCHED THEN UPDATE SET n=t.n+s.d RETURNING old.n AS before,new.n AS after,s.d")
    waiter.sendall(client.typed(b"Q", query.encode() + b"\0"))
    wait_for_row_lock()
    write("COMMIT", tag="COMMIT")
    frames = client.read_until_ready(waiter)
    assert runner.decode_wire_result(frames, include_types=True) == (
        [["20","23","3"]], None, "", ["before","after","d"], "MERGE 1", [23,23,23]), frames
    assert frames[-1] == (b"Z",b"I"), frames
    write("SELECT d FROM merge_lock_source WHERE k=11", rows=[("70",)],
          names=("d",), types=(23,), tag="SELECT 1")


def check_unkeyed_targets(runner, client, writer, waiter, *, reference=False):
    write = checked_queries(runner, client, writer)
    wait = checked_queries(runner, client, waiter)
    table = "merge_unkeyed_target"
    write(f"CREATE TABLE {table}(k int,n bigint CHECK(n>=0),note text,rev int DEFAULT 4)", tag="CREATE TABLE")
    write("CREATE SEQUENCE merge_unkeyed_seq START WITH 101", tag="CREATE SEQUENCE")
    write(f"INSERT INTO {table} VALUES (1,10,'',1),(1,10,'',1),(2,20,NULL,2)", tag="INSERT 0 3")
    prefix = f"MERGE INTO {table} t USING "
    write(prefix + "(VALUES(1,7)) s(k,d) ON t.k=s.k "
          "WHEN MATCHED THEN UPDATE SET n=nextval('merge_unkeyed_seq') "
          "RETURNING old.n AS before,new.n AS after,s.d,t.note",
          rows=[("10","101","7",""),("10","102","7","")], names=("before","after","d","note"),
          types=(20,20,23,25), tag="MERGE 2")
    write(prefix + "(VALUES(1),(1)) s(k) ON t.k=s.k WHEN MATCHED THEN DELETE", state="21000")
    write(prefix + "(VALUES(1),(2)) s(k) ON t.k=s.k "
          "WHEN MATCHED AND t.k=2 THEN UPDATE SET n=-1 WHEN MATCHED THEN UPDATE SET n=t.n+1", state="23514")
    write(f"SELECT k,n,note,rev FROM {table}", rows=[("1","101","","1"),("1","102","","1"),("2","20",None,"2")],
          names=("k","n","note","rev"), types=(23,20,25,23), tag="SELECT 3")
    write(prefix + "(VALUES(1,5)) s(k,d) ON t.k=s.k "
          "WHEN MATCHED THEN UPDATE SET (n,note)=(SELECT t.n+s.d,NULL::text),rev=DEFAULT "
          "RETURNING old.n AS before,t.n,old.note AS old_note,t.note,t.rev,s.d",
          rows=[("101","106","",None,"4","5"),("102","107","",None,"4","5")],
          names=("before","n","old_note","note","rev","d"), types=(20,20,25,25,23,23), tag="MERGE 2")
    write(prefix + "(VALUES(1)) s(k) ON t.k=s.k WHEN MATCHED THEN DELETE", tag="MERGE 2")
    write(f"INSERT INTO {table} VALUES (1,20,NULL,2)", tag="INSERT 0 1")

    wait("SET lock_timeout=8000", tag="SET")
    pid = int(client.data_row_values(client.simple_query(waiter, "SELECT pg_backend_pid()"))[0][0]) if reference else None
    write("BEGIN", tag="BEGIN", ready=b"T")
    write(f"UPDATE {table} SET k=2 WHERE k=1", tag="UPDATE 1", ready=b"T")
    # The two physical rows have identical values by the time MERGE locks both.
    query = (prefix + "(VALUES(1,7),(2,3)) s(k,d) ON t.k=s.k "
             "WHEN MATCHED THEN UPDATE SET n=t.n+s.d WHEN NOT MATCHED BY SOURCE THEN DELETE "
             "RETURNING merge_action() AS action,old.k,old.n AS before,new.n AS after,s.d")
    waiter.sendall(client.typed(b"Q", query.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer, waiter, table, pid)
    write("COMMIT", tag="COMMIT")
    frames = client.read_until_ready(waiter)
    rows, code, message, names, tag, types = runner.decode_wire_result(frames, include_types=True)
    assert (code, names, tag, types, frames[-1]) == (
        None, ["action","k","before","after","d"], "MERGE 2", [25,23,20,20,23], (b"Z",b"I")), (message, frames)
    assert [kind for kind, _ in frames] == [b"T",b"D",b"D",b"C",b"Z"], frames
    assert sorted(rows) == [["DELETE","2","20",None,"7"],["UPDATE","2","20","23","3"]], rows
    write(f"SELECT k,n,note,rev FROM {table}", rows=[("2","23",None,"2")],
          names=("k","n","note","rev"), types=(23,20,25,23), tag="SELECT 1")


def check_secondary_index_targets(runner, client, writer, waiter, *, reference=False, expect_probe=True):
    write = checked_queries(runner, client, writer)
    wait = checked_queries(runner, client, waiter)
    table = "merge_secondary_target"
    index = "merge_secondary_key"
    write(f"CREATE TABLE {table}(k bigint,n int CHECK(n>=0),note text)", tag="CREATE TABLE")
    wide = "".join(Random(23).choices("0123456789abcdefghijklmnopqrstuvwxyz", k=9000))
    write("BEGIN", tag="BEGIN", ready=b"T")
    duplicates = ",".join([f"(5,5,'{wide}')", *(["(5,10,'')"] * 160)])
    write(f"INSERT INTO {table} VALUES {duplicates}", tag="INSERT 0 161", ready=b"T")
    for start in range(1, 1025, 128):
        # One heavily repeated key is spread across the heap, while key 5
        # has a large group of adjacent duplicates.
        values = [f"({5000 if k >= 100 and k % 4 == 0 else k},{k},'{'x'*96}')"
                  for k in range(start, start + 128) if k != 5]
        write(f"INSERT INTO {table} VALUES " + ",".join(values), tag=f"INSERT 0 {len(values)}", ready=b"T")
    write(f"INSERT INTO {table} VALUES (NULL,4,NULL),('-9223372036854775808'::bigint,1,NULL),"
          "(9223372036854775807,2,'NULL')", tag="INSERT 0 3", ready=b"T")
    write("COMMIT", tag="COMMIT")
    write(f"CREATE INDEX {index} ON {table}(k DESC)", tag="CREATE INDEX")

    def counts(sock):
        frames = client.simple_query(sock, "SELECT * FROM pg_stat_tables")
        rows, code, message, _, _ = runner.decode_wire_result(frames)
        assert code is None, message
        return tuple(int(value) for value in next(row for row in rows if row[0] == table)[3:5])

    def merge(source, branch, *, scans, sock=writer, **expected):
        before = counts(sock) if not reference else None
        checked_queries(runner, client, sock)(f"MERGE INTO {table} t USING {source} {branch}", **expected)
        if before is not None:
            delta = tuple(end - start for end, start in zip(counts(sock), before))
            wanted = scans if expect_probe else (0, 0)
            assert delta == wanted, (source, branch, delta, wanted)

    merge("(VALUES (5::smallint,7)) s(k,d)", "ON t.k=s.k WHEN MATCHED THEN UPDATE SET n=t.n+s.d "
          "RETURNING old.n AS before,t.n,t.note,s.d", scans=(1,161), tag="MERGE 161",
          rows=[("5","12",wide,"7"), *([("10","17","","7")] * 160)],
          names=("before","n","note","d"), types=(23,23,25,23))
    merge("(VALUES ('-9223372036854775808'::bigint),(9223372036854775807),(NULL),(4000)) s(k)",
          "ON s.k=t.k WHEN MATCHED THEN DELETE RETURNING t.k,t.note", scans=(1,2), tag="MERGE 2",
          rows=[("-9223372036854775808",None),("9223372036854775807","NULL")], names=("k","note"), types=(20,25))
    merge("(VALUES (4000)) s(k)", "ON s.k=t.k WHEN NOT MATCHED THEN INSERT VALUES(s.k,3,NULL)",
          scans=(1,0), tag="MERGE 1")
    merge("(VALUES (5000)) s(k)", "ON s.k=t.k WHEN MATCHED THEN DO NOTHING", scans=(0,0), tag="MERGE 0")
    merge("(VALUES (77),(77)) s(k)", "ON s.k=t.k WHEN MATCHED THEN UPDATE SET n=t.n+1",
          scans=(1,1), state="21000")
    merge("(VALUES (78),(79)) s(k)", "ON t.k=s.k WHEN MATCHED AND s.k=79 THEN UPDATE SET n=-1 "
          "WHEN MATCHED THEN UPDATE SET n=t.n+1", scans=(1,2), state="23514")
    write(f"SELECT n FROM {table} WHERE k IN (77,78,79)", rows=[("77",),("78",),("79",)],
          names=("n",), types=(23,), tag="SELECT 3")
    merge("(VALUES (6)) s(k)", "ON t.k=s.k AND t.n>0 WHEN MATCHED THEN UPDATE SET n=t.n+1",
          scans=(0,0), tag="MERGE 1")
    merge("(VALUES (6)) s(k)", "ON t.k=s.k WHEN NOT MATCHED BY SOURCE AND t.k=7 THEN DELETE",
          scans=(0,0), tag="MERGE 1")

    wait("SET lock_timeout=8000", tag="SET")
    pid = int(client.data_row_values(client.simple_query(waiter, "SELECT pg_backend_pid()"))[0][0]) if reference else None
    write("BEGIN", tag="BEGIN", ready=b"T")
    write(f"UPDATE {table} SET n=80 WHERE k=8", tag="UPDATE 1", ready=b"T")
    before = counts(writer) if not reference else None
    request = (f"MERGE INTO {table} t USING (VALUES(8,3)) s(k,d) ON t.k=s.k "
               "WHEN MATCHED THEN UPDATE SET n=t.n+s.d RETURNING old.n AS before,t.n,s.d")
    waiter.sendall(client.typed(b"Q", request.encode() + b"\0"))
    wait_for_merge_row_lock(runner, client, writer, waiter, table, pid)
    write("COMMIT", tag="COMMIT")
    frames = client.read_until_ready(waiter)
    assert runner.decode_wire_result(frames, include_types=True) == (
        [["80","83","3"]], None, "", ["before","n","d"], "MERGE 1", [23,23,23]), frames
    assert frames[-1] == (b"Z", b"I"), frames
    if before is not None:
        assert counts(writer) == before

    wait("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
    wait(f"SELECT n FROM {table} WHERE k=77", rows=[("77",)], names=("n",), types=(23,), tag="SELECT 1", ready=b"T")
    write(f"UPDATE {table} SET k=8000 WHERE k=77", tag="UPDATE 1")
    merge("(VALUES (77)) s(k)", "ON s.k=t.k WHEN MATCHED THEN DO NOTHING "
          "WHEN NOT MATCHED THEN INSERT VALUES(s.k,1,'wrong')", scans=(0,0), sock=waiter, tag="MERGE 0", ready=b"T")
    wait("COMMIT", tag="COMMIT")

    write("BEGIN", tag="BEGIN", ready=b"T")
    write(f"UPDATE {table} SET k=8001 WHERE k=78", tag="UPDATE 1", ready=b"T")
    merge("(VALUES (8001)) s(k)", "ON t.k=s.k WHEN MATCHED THEN UPDATE SET n=t.n+1 RETURNING t.n",
          scans=(0,0), tag="MERGE 1", rows=[("79",)], names=("n",), types=(23,), ready=b"T")
    write("ROLLBACK", tag="ROLLBACK")
    many_keys = ",".join(f"({k})" for k in range(1, 513))
    merge(f"(VALUES {many_keys}) s(k)", "ON t.k=s.k WHEN MATCHED THEN DO NOTHING", scans=(0,0), tag="MERGE 0")

    write(f"DROP INDEX {index}", tag="DROP INDEX")
    write(f"CREATE INDEX {index} ON {table}(k) WHERE n>1000", tag="CREATE INDEX")
    merge("(VALUES (10)) s(k)", "ON t.k=s.k WHEN MATCHED THEN UPDATE SET n=t.n+1 RETURNING t.n",
          scans=(0,0), tag="MERGE 1", rows=[("11",)], names=("n",), types=(23,))


def check_heap_key_filter(runner, client, sock, *, reference=False):
    check = checked_queries(runner, client, sock)
    table = "merge_heap_filter_target"
    long_note = "".join(Random(37).choices("abcdefghijklmnopqrstuvwxyz0123456789", k=9000))
    check(f"CREATE TABLE {table}(note text,i smallint,k bigint,n int CHECK(n>=0))", tag="CREATE TABLE")
    check(f"INSERT INTO {table} VALUES ('{long_note}',1,9007199254740993,10),"
          "('',2,9007199254740993,20),('NULL',3,9007199254740992,30),(NULL,4,NULL,40),"
          "(NULL,5,'-9223372036854775808'::bigint,50)", tag="INSERT 0 5")
    prefix = f"MERGE INTO {table} t USING "
    suffix = " RETURNING t.i,t.k,old.n AS before,t.n,t.note,s.delta"
    result = dict(names=("i","k","before","n","note","delta"), types=(21,20,23,23,25,23))
    check(prefix + "(VALUES(9007199254740993,7),('-9223372036854775808'::bigint,3)) s(k,delta) "
          "ON s.k=t.k WHEN MATCHED THEN UPDATE SET n=t.n+s.delta" + suffix, tag="MERGE 3",
          rows=[("1","9007199254740993","10","17",long_note,"7"),
                ("2","9007199254740993","20","27","","7"),
                ("5","-9223372036854775808","50","53",None,"3")], **result)
    check(prefix + "(VALUES(9007199254740993),(9007199254740993)) s(k) "
          "ON t.k=s.k WHEN MATCHED THEN UPDATE SET n=n+1", state="21000")
    check(prefix + "(VALUES(9007199254740993),(9007199254740992)) s(k) ON t.k=s.k "
          "WHEN MATCHED AND t.i=3 THEN UPDATE SET n=-1 WHEN MATCHED THEN UPDATE SET n=n+1", state="23514")
    check(prefix + "(VALUES(9007199254740993,1)) s(k,delta) ON t.k=s.k AND t.n>=20 "
          "WHEN MATCHED THEN UPDATE SET n=t.n+s.delta" + suffix, tag="MERGE 1",
          rows=[("2","9007199254740993","27","28","","1")], **result)
    check(prefix + "(VALUES(NULL::bigint,9)) s(k,delta) ON t.k=s.k WHEN MATCHED THEN DELETE "
          "WHEN NOT MATCHED THEN INSERT VALUES('',6,s.k,s.delta)" + suffix, tag="MERGE 1",
          rows=[("6",None,None,"9","","9")], **result)
    check(prefix + "(VALUES(0)) s(k) ON t.k=s.k WHEN NOT MATCHED BY SOURCE AND t.i=3 THEN DELETE "
          "RETURNING old.i,old.note", rows=[("3","NULL")], names=("i","note"), types=(21,25), tag="MERGE 1")
    check(prefix + "(SELECT 0 AS k WHERE false) s ON t.k=s.k WHEN NOT MATCHED THEN INSERT VALUES('',7,s.k,0)",
          tag="MERGE 0")
    check(f"SELECT i,n,note FROM {table}", tag="SELECT 5", names=("i","n","note"), types=(21,23,25),
          rows=[("1","17",long_note),("2","28",""),("4","40",None),("5","53",None),("6","9","")])

    # The product's AND evaluation visits NULL target keys as well as equal
    # keys. Assert the same call order and count through the prefilter.
    if not reference:
        check("CREATE SEQUENCE merge_heap_filter_calls", tag="CREATE SEQUENCE")
        check(prefix + "(VALUES(9007199254740993)) s(k) ON t.k=s.k AND nextval('merge_heap_filter_calls')>0 "
              "WHEN MATCHED THEN UPDATE SET n=n+1", tag="MERGE 2")
        check("SELECT nextval('merge_heap_filter_calls') AS calls", rows=[("5",)], names=("calls",), types=(20,), tag="SELECT 1")


def check_returning_stars(runner, client, sock, *, reference=False):
    check = checked_queries(runner, client, sock)
    target, source = "merge_star_target", "merge_star_source"
    check(f"CREATE TABLE {target}(id int PRIMARY KEY,qty bigint)", tag="CREATE TABLE")
    check(f"CREATE TABLE {source}(code int,amount bigint,label varchar(7))", tag="CREATE TABLE")
    check(f"INSERT INTO {target} VALUES (1,10),(3,30)", tag="INSERT 0 2")
    check(f"INSERT INTO {source} VALUES (1,9007199254740993,''),(2,17,NULL)", tag="INSERT 0 2")
    prefix = f'MERGE INTO {target} t USING {source} AS "Input" ON t.id="Input".code '
    check(prefix + 'WHEN MATCHED THEN UPDATE SET qty="Input".amount '
          'WHEN NOT MATCHED BY SOURCE THEN DELETE '
          'WHEN NOT MATCHED THEN INSERT VALUES("Input".code,"Input".amount) '
          'RETURNING merge_action() AS action,"Input".*,OLD.qty AS before,NEW.qty AS after',
          rows=[("UPDATE","1","9007199254740993","","10","9007199254740993"),
                ("DELETE",None,None,None,"30",None),("INSERT","2","17",None,None,"17")],
          names=("action","code","amount","label","before","after"), types=(25,23,20,1043,20,20), tag="MERGE 3")
    check(prefix + 'WHEN MATCHED AND t.id=2 THEN UPDATE SET qty=t.qty+1 RETURNING *',
          rows=[("2","17",None,"2","18")], names=("code","amount","label","id","qty"),
          types=(23,20,1043,23,20), tag="MERGE 1")
    check(prefix + 'WHEN MATCHED THEN UPDATE SET qty=0 RETURNING typo.*', state="42P01")
    check(prefix + 'WHEN MATCHED THEN UPDATE SET qty=0 RETURNING WITH (OLD AS "Input") "Input".*', state="42712")

    duplicate = f"MERGE INTO {target} t USING (SELECT code,amount AS detail,label AS detail FROM {source}) s "
    check(duplicate + "ON t.id=s.code WHEN MATCHED AND t.id=2 THEN UPDATE SET qty=t.qty+1 "
          "RETURNING t.*,s.* AS ignored",
          rows=[("2","19","2","17",None)], names=("id","qty","code","detail","detail"),
          types=(23,20,23,20,1043), tag="MERGE 1")
    check(duplicate + "ON t.id=s.code WHEN MATCHED THEN UPDATE SET qty=0 RETURNING s.detail", state="42702")
    check(f"MERGE INTO {target} t USING (VALUES(2,'NULL'::text)) old(code,label) ON t.id=old.code "
          "WHEN MATCHED THEN UPDATE SET qty=t.qty RETURNING old.*,t.qty",
          rows=[("2","NULL","19")], names=("code","label","qty"), types=(23,25,20), tag="MERGE 1")

    def origin(table):
        frames = client.simple_query(sock, f"SELECT '{table}'::regclass::oid")
        return int(client.data_row_values(frames)[0][0])

    sql = (prefix + "WHEN MATCHED AND t.id=$1::integer THEN UPDATE SET qty=t.qty+1 "
           'RETURNING "Input".*,t.qty')
    statement = b"merge_star_binary\0"
    sync = client.typed(b"S")
    parameter = struct.pack("!HI",1,23)
    request = client.typed(b"P", statement + sql.encode() + b"\0" + parameter)
    request += client.typed(b"D", b"S" + statement) + sync
    source_oid, target_oid = origin(source), origin(target)
    fields = [(b"code",source_oid,1,23,4,-1),(b"amount",source_oid,2,20,8,-1),
              (b"label",source_oid,3,1043,-1,11),(b"qty",target_oid,2,20,8,-1)]
    sock.sendall(request)
    described = client.read_until_ready(sock)
    assert [kind for kind,_ in described] == [b"1",b"t",b"T",b"Z"], described
    assert described[1][1] == parameter and described[-1] == (b"Z",b"I"), described
    assert client.row_description_fields(described) == [(*field,0) for field in fields], described
    for key, expected, count in [(1, [[struct.pack("!i",1),struct.pack("!q",9007199254740993),b"",
                                     struct.pack("!q",9007199254740994)]], 1), (99, [], 0)]:
        args = struct.pack("!HHHiiHH",1,1,1,4,key,1,1)
        sock.sendall(client.typed(b"B", b"\0" + statement + args) + client.typed(b"D",b"P\0") +
                     client.typed(b"E",b"\0" + bytes(4)) + sync)
        executed = client.read_until_ready(sock)
        assert [kind for kind,_ in executed] == [b"2",b"T",*([b"D"] * count),b"C",b"Z"], executed
        assert client.row_description_fields(executed) == [(*field,1) for field in fields], executed
        assert client.data_row_values(executed) == expected, executed
        assert executed[-2:] == [(b"C",f"MERGE {count}\0".encode()),(b"Z",b"I")], executed

    simple = client.simple_query(sock, prefix + "WHEN MATCHED AND t.id=2 THEN UPDATE SET qty=t.qty RETURNING *")
    target_id = (b"id",target_oid,1,23,4,-1)
    assert client.row_description_fields(simple) == [(*field,0) for field in (*fields[:3],target_id,fields[3])], simple
    assert client.data_row_values(simple) == [[b"2",b"17",None,b"2",b"19"]], simple
    assert simple[-2:] == [(b"C",b"MERGE 1\0"),(b"Z",b"I")], simple

    check("CREATE TABLE merge_star_generated(code int, twice int GENERATED ALWAYS AS (code*2) VIRTUAL)",
          tag="CREATE TABLE")
    check("INSERT INTO merge_star_generated(code) VALUES (2)", tag="INSERT 0 1")
    check(f"MERGE INTO {target} t USING merge_star_generated s ON t.id=s.code "
          "WHEN MATCHED THEN UPDATE SET qty=t.qty WHEN NOT MATCHED BY SOURCE THEN DELETE RETURNING s.*,t.id",
          rows=[("2","4","2"),(None,None,"1")], names=("code","twice","id"), types=(23,23,23), tag="MERGE 2")

    if not reference:
        check(f"MERGE INTO {target} t USING {source} a INNER JOIN {source} b ON b.code=1 "
              "ON t.id=a.code WHEN MATCHED THEN UPDATE SET qty=t.qty RETURNING *,b.*",
              rows=[("2","17",None,"1","9007199254740993","","2","19","1","9007199254740993","")],
              names=("code","amount","label","code","amount","label","id","qty","code","amount","label"),
              types=(23,20,1043,23,20,1043,23,20,23,20,1043), tag="MERGE 1")


def check_returning_actions(runner, client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE merge_action_target(id int PRIMARY KEY, qty int, merge_action text)", tag="CREATE TABLE")
    check("INSERT INTO merge_action_target VALUES (1,10,'original'),(2,20,'removed')", tag="INSERT 0 2")
    base = "MERGE INTO merge_action_target t USING "
    clauses = (" ON t.id=s.id WHEN MATCHED AND s.n<0 THEN DELETE "
               "WHEN MATCHED THEN UPDATE SET qty=s.n "
               "WHEN NOT MATCHED AND s.n>=0 THEN INSERT VALUES(s.id,s.n,'inserted')")
    check(base + "(VALUES(1,11),(2,-1),(3,30)) s(id,n)" + clauses +
          " RETURNING t.id,MERGE_ACTION() AS action,lower(merge_action()) || ':' || t.qty::text AS summary,"
          "CASE merge_action() WHEN 'UPDATE' THEN new.qty-old.qty ELSE 0 END AS delta,"
          "ARRAY[merge_action(),t.merge_action] AS pair",
          rows=[("1", "UPDATE", "update:11", "1", "{UPDATE,original}"),
                ("2", "DELETE", "delete:20", "0", "{DELETE,removed}"),
                ("3", "INSERT", "insert:30", "0", "{INSERT,inserted}")],
          types=(23, 25, 25, 23, 1009), names=("id", "action", "summary", "delta", "pair"), tag="MERGE 3")

    sql = (base + "(VALUES($1::int,$2::int)) s(id,n)" + clauses +
           " RETURNING concat(merge_action(),':',"
           "(CASE WHEN merge_action()='DELETE' THEN old.qty ELSE new.qty END)::text,':',s.n::text) AS summary")
    statement = b"merge_action_binary\0"
    sync = client.typed(b"S")
    parameters = struct.pack("!HII", 2, 23, 23)
    sock.sendall(client.typed(b"P", statement + sql.encode() + b"\0" + parameters) +
                 client.typed(b"D", b"S" + statement) + sync)
    described = client.read_until_ready(sock)
    fields = [(b"summary", 0, 0, 25, -1, -1)]
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameters, described
    assert client.row_description_fields(described) == [(*field, 0) for field in fields], described
    for number, expected in ((40, b"INSERT:40:40"), (41, b"UPDATE:41:41"), (-1, b"DELETE:41:-1"), (-2, None)):
        args = struct.pack("!HHHiiiiHH", 1, 1, 2, 4, 10, 4, number, 1, 1)
        sock.sendall(client.typed(b"B", b"\0" + statement + args) + client.typed(b"D", b"P\0") +
                     client.typed(b"E", b"\0" + bytes(4)) + sync)
        frames = client.read_until_ready(sock)
        assert client.row_description_fields(frames) == [(*field, 1) for field in fields], frames
        assert client.data_row_values(frames) == ([] if expected is None else [[expected]]), frames
        assert frames[-2:] == [(b"C", b"MERGE 0\0" if expected is None else b"MERGE 1\0"), (b"Z", b"I")], frames

    committed = [("1", "11"), ("3", "30")]
    check("BEGIN", tag="BEGIN", ready=b"T")
    check("WITH changes AS (" + base + "(VALUES(1,90)) s(id,n)" + clauses +
          " RETURNING concat(merge_action(),':',new.qty::text) AS summary) SELECT summary FROM changes",
          rows=[("UPDATE:90",)], names=("summary",), types=(25,), tag="SELECT 1", ready=b"T")
    check("ROLLBACK", tag="ROLLBACK")
    check(base + "(VALUES(1,100),(3,300)) s(id,n)" + clauses +
          " RETURNING CASE WHEN t.id=3 AND merge_action()='UPDATE' THEN 1/(t.qty-t.qty) ELSE t.qty END",
          state="22012")
    for invalid in ("merge_action(1)", "merge_action() FILTER (WHERE false)", "merge_action() OVER ()"):
        check(base + "(VALUES(1,100)) s(id,n)" + clauses + " RETURNING " + invalid, state="42601")
    check("SELECT merge_action()", state="42601")
    check('SELECT "merge_action"()', state="42883")
    check("SELECT pg_catalog.merge_action()", state="42883")
    check(base + "(VALUES (1,100)) s(id,n) ON merge_action()='UPDATE' WHEN MATCHED THEN DELETE", state="42601")
    check("SELECT id,qty FROM merge_action_target ORDER BY id", rows=committed,
          names=("id", "qty"), types=(23, 23), tag="SELECT 2")


def check_returning_subqueries(runner, client, sock):
    check = checked_queries(runner, client, sock)
    check("CREATE TABLE merge_subquery_target(id int PRIMARY KEY, qty int)", tag="CREATE TABLE")
    check("CREATE TABLE merge_subquery_lookup(id int PRIMARY KEY, label text)", tag="CREATE TABLE")
    check("INSERT INTO merge_subquery_target VALUES (1,10),(2,20)", tag="INSERT 0 2")
    check("INSERT INTO merge_subquery_lookup VALUES (1,'one'),(3,'three')", tag="INSERT 0 2")
    base = "MERGE INTO merge_subquery_target t USING "
    actions = (" ON t.id=s.id WHEN MATCHED AND s.n<0 THEN DELETE "
               "WHEN MATCHED THEN UPDATE SET qty=s.n "
               "WHEN NOT MATCHED AND s.n>=0 THEN INSERT VALUES(s.id,s.n)")
    check(base + "(VALUES(1,11),(2,-1),(3,30)) s(id,n)" + actions +
          " RETURNING WITH (OLD AS before_row,NEW AS after_row) t.id,"
          "(SELECT concat(merge_action(),':',before_row.qty,':',after_row.qty)) AS change,"
          "(SELECT q.label FROM merge_subquery_lookup q WHERE q.id=t.id) AS label,"
          "(SELECT q.qty FROM merge_subquery_target q WHERE q.id=t.id) AS from_snapshot,"
          "(SELECT s.n) AS source_qty",
          rows=[("1", "UPDATE:10:11", "one", "10", "11"),
                ("2", "DELETE:20:", None, "20", "-1"),
                ("3", "INSERT::30", "three", None, "30")],
          names=("id", "change", "label", "from_snapshot", "source_qty"),
          types=(23, 25, 25, 23, 23), tag="MERGE 3")

    check("BEGIN", tag="BEGIN", ready=b"T")
    check("WITH requested(id,n) AS (VALUES (1,55)), changes AS (" + base + "requested s" + actions +
          " RETURNING (SELECT r.n FROM requested r WHERE r.id=t.id) + new.qty AS total) "
          "SELECT total FROM changes",
          rows=[("110",)], names=("total",), types=(23,), tag="SELECT 1", ready=b"T")
    check("ROLLBACK", tag="ROLLBACK")
    check(base + "(VALUES(1,110),(3,330)) s(id,n)" + actions +
          " RETURNING CASE WHEN t.id=3 THEN (SELECT id FROM merge_subquery_lookup) ELSE new.qty END AS value",
          state="21000")
    check(base + "(VALUES(1,100)) s(id,n)" + actions + " RETURNING (SELECT t.id,t.qty)", state="42601")
    check("SELECT id,qty FROM merge_subquery_target ORDER BY id",
          rows=[("1", "11"), ("3", "30")], names=("id", "qty"), types=(23, 23), tag="SELECT 2")
    check("CREATE SEQUENCE merge_subquery_calls", tag="CREATE SEQUENCE")
    check(base + "(VALUES(1,11),(3,30)) s(id,n)" + actions +
          " RETURNING t.id,(SELECT nextval('merge_subquery_calls')) AS calls",
          rows=[("1", "1"), ("3", "1")], names=("id", "calls"), types=(23, 20), tag="MERGE 2")
    check("SELECT currval('merge_subquery_calls') AS calls", rows=[("1",)],
          names=("calls",), types=(20,), tag="SELECT 1")
    check(base + "(VALUES(1,11)) s(sid,n) ON t.id=s.sid WHEN MATCHED THEN DO NOTHING "
          "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET qty=t.qty "
          "RETURNING *,ARRAY(SELECT t.id*2) AS ids,(SELECT s.n) AS input",
          rows=[(None, None, "3", "30", "{6}", None)],
          names=("sid", "n", "id", "qty", "ids", "input"),
          types=(23, 23, 23, 23, 1007, 23), tag="MERGE 1")
    check("CREATE ROLE merge_subquery_reader", tag="CREATE ROLE")
    check("GRANT SELECT,UPDATE ON merge_subquery_target TO merge_subquery_reader", tag="GRANT")
    check("SET ROLE merge_subquery_reader", tag="SET")
    check(base + "(VALUES(1)) s(id) ON t.id=s.id WHEN MATCHED THEN UPDATE SET qty=99 "
          "RETURNING (SELECT q.label FROM merge_subquery_lookup q WHERE q.id=t.id)", state="42501")
    check("RESET ROLE", tag="RESET")
    check("SELECT qty FROM merge_subquery_target WHERE id=1", rows=[("11",)],
          names=("qty",), types=(23,), tag="SELECT 1")

    sql = base + "(VALUES($1::int,$2::int)) s(id,n)" + actions + " RETURNING (SELECT s.n+new.qty) AS total"
    statement = b"merge_subquery_binary\0"
    sync = client.typed(b"S")
    parameters = struct.pack("!HII", 2, 23, 23)
    sock.sendall(client.typed(b"P", statement + sql.encode() + b"\0" + parameters) +
                 client.typed(b"D", b"S" + statement) + sync)
    described = client.read_until_ready(sock)
    fields = [(b"total", 0, 0, 23, 4, -1)]
    assert [kind for kind, _ in described] == [b"1", b"t", b"T", b"Z"], described
    assert described[1][1] == parameters and client.row_description_fields(described) == [
        (*field, 0) for field in fields], described
    for key, qty, expected in ((8, 40, [[struct.pack("!i", 80)]]), (8, 41, [[struct.pack("!i", 82)]]),
                               (8, -1, [[None]]), (8, -2, [])):
        args = struct.pack("!HHHiiiiHH", 1, 1, 2, 4, key, 4, qty, 1, 1)
        sock.sendall(client.typed(b"B", b"\0" + statement + args) + client.typed(b"D", b"P\0") +
                     client.typed(b"E", b"\0" + bytes(4)) + sync)
        frames = client.read_until_ready(sock)
        assert client.row_description_fields(frames) == [(*field, 1) for field in fields], frames
        assert client.data_row_values(frames) == expected, frames
        assert frames[-2:] == [(b"C", f"MERGE {len(expected)}\0".encode()), (b"Z", b"I")], frames


def check_view_sources(runner, client, sock):
    check = checked_queries(runner, client, sock)
    target, base = "merge_view_dest", "merge_view_shipments"
    check(f"CREATE TABLE {target}(id int PRIMARY KEY,n bigint)", tag="CREATE TABLE")
    check(f"INSERT INTO {target} VALUES(1,10),(2,20)", tag="INSERT 0 2")
    check(f"CREATE TABLE {base}(k int,qty int,tag varchar(9))", tag="CREATE TABLE")
    check(f"INSERT INTO {base} VALUES(1,2,'skip'),(1,3,''),(2,4,NULL),(3,5,'fresh')", tag="INSERT 0 4")
    check(f'CREATE VIEW "RecentShipments" AS SELECT k,qty,tag FROM {base} WHERE qty>=3', tag="CREATE VIEW")
    check('CREATE VIEW merge_view_roll AS SELECT k,qty::bigint*2 AS amount,tag FROM "RecentShipments" WHERE k<=2',
          tag="CREATE VIEW")
    check(f'MERGE INTO {target} t USING "RecentShipments" ON t.id="RecentShipments".k '
          'WHEN MATCHED THEN UPDATE SET n=t.n+"RecentShipments".qty '
          'WHEN NOT MATCHED THEN INSERT VALUES("RecentShipments".k,"RecentShipments".qty) '
          'RETURNING "RecentShipments".*,t.n', tag="MERGE 3",
          rows=[("1","3","","13"),("2","4",None,"24"),("3","5","fresh","5")],
          names=("k","qty","tag","n"), types=(23,23,1043,20))
    check(f"MERGE INTO {target} t USING (SELECT k,amount,tag FROM merge_view_roll WHERE k=2) s "
          "ON t.id=s.k WHEN MATCHED THEN UPDATE SET n=t.n+s.amount RETURNING s.*,t.n", tag="MERGE 1",
          rows=[("2","8",None,"32")], names=("k","amount","tag","n"), types=(23,20,1043,20))
    check(f"MERGE INTO {target} t USING merge_view_roll s(id,step,label) ON t.id=s.id "
          "WHEN MATCHED AND s.id=1 THEN UPDATE SET n=t.n+s.step RETURNING s.*,old.n AS prior,t.n", tag="MERGE 1",
          rows=[("1","6","","13","19")], names=("id","step","label","prior","n"), types=(23,20,1043,20,20))
    check(f"MERGE INTO {target} t USING merge_view_roll s ON t.id=s.k "
          "WHEN MATCHED THEN UPDATE SET n=0 RETURNING merge_view_roll.*", state="42P01")

    named = (f"MERGE INTO {target} t USING merge_view_roll s ON t.id=s.k "
             "WHEN MATCHED AND s.k=$1::int THEN UPDATE SET n=t.n RETURNING s.tag,amount,t.n")
    statement = b"merge_view_binary\0"
    parameter = struct.pack("!HI", 1, 23)
    sync = client.typed(b"S")
    origin = lambda name: int(client.data_row_values(client.simple_query(sock, f"SELECT '{name}'::regclass::oid"))[0][0])
    fields = [(b"tag",origin("merge_view_roll"),3,1043,-1,13),
              (b"amount",origin("merge_view_roll"),2,20,8,-1),(b"n",origin(target),2,20,8,-1)]
    sock.sendall(client.typed(b"P", statement + named.encode() + b"\0" + parameter) +
                 client.typed(b"D", b"S" + statement) + sync)
    described = client.read_until_ready(sock)
    assert [kind for kind,_ in described] == [b"1",b"t",b"T",b"Z"], described
    assert described[1][1] == parameter and described[-1] == (b"Z",b"I"), described
    assert client.row_description_fields(described) == [(*field,0) for field in fields], described
    args = struct.pack("!HHHiiHH", 1,1,1,4,1,1,1)
    sock.sendall(client.typed(b"B", b"\0" + statement + args) + client.typed(b"D",b"P\0") +
                 client.typed(b"E", b"\0" + bytes(4)) + sync)
    result = client.read_until_ready(sock)
    assert [kind for kind,_ in result] == [b"2",b"T",b"D",b"C",b"Z"], result
    assert client.row_description_fields(result) == [(*field,1) for field in fields], result
    assert client.data_row_values(result) == [[b"",struct.pack("!q",6),struct.pack("!q",19)]], result
    assert result[-2:] == [(b"C",b"MERGE 1\0"),(b"Z",b"I")], result

    check(f"CREATE MATERIALIZED VIEW merge_view_daily AS SELECT k,qty FROM {base} WHERE qty>=3", tag="SELECT 3")
    check(f"UPDATE {base} SET qty=9 WHERE k=1 AND qty=3", tag="UPDATE 1")
    deferred = (f"MERGE INTO {target} t USING merge_view_daily s ON t.id=s.k "
                "WHEN MATCHED AND s.k=1 THEN UPDATE SET n=t.n+s.qty RETURNING s.*,t.n")
    check(deferred, rows=[("1","3","22")], names=("k","qty","n"), types=(23,23,20), tag="MERGE 1")
    check("REFRESH MATERIALIZED VIEW merge_view_daily", tag="REFRESH MATERIALIZED VIEW")
    check(deferred, rows=[("1","9","31")], names=("k","qty","n"), types=(23,23,20), tag="MERGE 1")
    check(f"CREATE MATERIALIZED VIEW merge_view_empty AS SELECT k,qty FROM {base} WITH NO DATA",
          tag="CREATE MATERIALIZED VIEW")
    check(f"MERGE INTO {target} t USING merge_view_empty s ON t.id=s.k WHEN MATCHED THEN UPDATE SET n=0", state="55000")
    check(f"CREATE MATERIALIZED VIEW merge_view_no_rows AS SELECT k,qty FROM {base} WHERE qty<0", tag="SELECT 0")
    check(f"MERGE INTO {target} t USING merge_view_no_rows s ON t.id=s.k WHEN MATCHED THEN UPDATE SET n=0 "
          "RETURNING s.qty", names=("qty",), types=(23,), tag="MERGE 0")
    check(f"SELECT id,n FROM {target}", rows=[("1","31"),("2","32"),("3","5")],
          names=("id","n"), types=(23,20), tag="SELECT 3")

    check('CREATE SCHEMA "MergeViews"', tag="CREATE SCHEMA")
    check(f'CREATE VIEW "MergeViews"."InventorySnapshot" AS SELECT id AS k,n AS qty FROM {target}',
          tag="CREATE VIEW")
    check(f'MERGE INTO {target} t USING "MergeViews"."InventorySnapshot" ON t.id="InventorySnapshot".k+1 '
          'WHEN MATCHED THEN UPDATE SET n="InventorySnapshot".qty RETURNING t.id,"InventorySnapshot".qty,t.n',
          rows=[("2","31","31"),("3","32","32")], names=("id","qty","n"), types=(23,20,20), tag="MERGE 2")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "merge_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    sock = server["sock"]

    def query(sql):
        return runner.decode_wire_result(
            client.simple_query(sock, sql), include_types=True)

    try:
        setup = [
            "CREATE TABLE merge_wire_target (id INT PRIMARY KEY, val INT UNIQUE);",
            "CREATE TABLE merge_wire_source (id INT, val INT);",
            "INSERT INTO merge_wire_target VALUES (1, 10), (2, 20), (3, 30);",
            "INSERT INTO merge_wire_source VALUES (1, 110), (2, 220), "
            "(4, 440), (5, -1);",
        ]
        for sql in setup:
            _, state, message, _, _, _ = query(sql)
            assert state is None, (sql, state, message)

        rows, state, message, headers, command_tag, type_oids = query(
            "MERGE INTO merge_wire_target AS dst "
            "USING merge_wire_source AS src ON dst.id = src.id "
            "WHEN MATCHED AND src.val > 200 THEN DELETE "
            "WHEN MATCHED AND src.val < 0 THEN DO NOTHING "
            "WHEN MATCHED THEN UPDATE SET val = src.val "
            "WHEN NOT MATCHED BY TARGET AND src.val < 0 THEN DO NOTHING "
            "WHEN NOT MATCHED BY TARGET THEN INSERT (id, val) "
            "VALUES (src.id, src.val) "
            "WHEN NOT MATCHED BY SOURCE THEN DELETE "
            "RETURNING id, val;")
        assert state is None, (state, message)
        assert sorted(rows) == sorted([
            ["1", "110"], ["2", "20"], ["3", "30"], ["4", "440"]
        ]), rows
        assert headers == ["id", "val"], headers
        assert type_oids == [23, 23], type_oids
        assert command_tag == "MERGE 4", command_tag

        rows, state, message, _, command_tag, _ = query(
            "SELECT id, val FROM merge_wire_target ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "110"], ["4", "440"]], rows
        assert command_tag == "SELECT 2", command_tag

        rows, state, message, headers, command_tag, type_oids = query(
            "MERGE INTO merge_wire_target AS dst "
            "USING merge_wire_source AS src ON dst.id = src.id "
            "WHEN MATCHED THEN DO NOTHING;")
        assert state is None, (state, message)
        assert rows == [] and headers == [] and type_oids == [], (
            rows, headers, type_oids)
        assert command_tag == "MERGE 0", command_tag

        null_setup = [
            "CREATE TABLE merge_text_target (id INT PRIMARY KEY, val TEXT);",
            "CREATE TABLE merge_text_source (id INT, val TEXT);",
            "INSERT INTO merge_text_source VALUES "
            "(1, ''), (2, NULL), (3, 'NULL');",
        ]
        for sql in null_setup:
            _, state, message, _, _, _ = query(sql)
            assert state is None, (sql, state, message)
        rows, state, message, headers, command_tag, type_oids = query(
            "MERGE INTO merge_text_target AS dst "
            "USING merge_text_source AS src ON dst.id = src.id "
            "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val) "
            "RETURNING id, val;")
        assert state is None, (state, message)
        assert rows == [["1", ""], ["2", None], ["3", "NULL"]], rows
        assert headers == ["id", "val"], headers
        assert type_oids == [23, 25], type_oids
        assert command_tag == "MERGE 3", command_tag

        atomic_setup = [
            "CREATE TABLE merge_atomic_target "
            "(id INT PRIMARY KEY, val INT UNIQUE);",
            "CREATE TABLE merge_atomic_source (id INT, val INT);",
            "INSERT INTO merge_atomic_target VALUES (1, 10), (2, 20);",
            "INSERT INTO merge_atomic_source VALUES (1, 30), (3, 20);",
        ]
        for sql in atomic_setup:
            _, state, message, _, _, _ = query(sql)
            assert state is None, (sql, state, message)
        _, state, _, _, _, _ = query(
            "MERGE INTO merge_atomic_target AS dst "
            "USING merge_atomic_source AS src ON dst.id = src.id "
            "WHEN MATCHED THEN UPDATE SET val = src.val "
            "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val);")
        assert state == "23505", state
        rows, state, message, _, _, _ = query(
            "SELECT id, val FROM merge_atomic_target ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "10"], ["2", "20"]], rows

        cardinality_setup = [
            "CREATE TABLE merge_card_target (id INT PRIMARY KEY, val INT);",
            "CREATE TABLE merge_card_source (id INT, val INT);",
            "INSERT INTO merge_card_target VALUES (1, 10);",
            "INSERT INTO merge_card_source VALUES (1, 11), (1, 12);",
        ]
        for sql in cardinality_setup:
            _, state, message, _, _, _ = query(sql)
            assert state is None, (sql, state, message)
        _, state, _, _, _, _ = query(
            "MERGE INTO merge_card_target AS dst "
            "USING merge_card_source AS src ON dst.id = src.id "
            "WHEN MATCHED THEN UPDATE SET val = src.val;")
        assert state == "21000", state
        rows, state, message, _, _, _ = query(
            "SELECT id, val FROM merge_card_target;")
        assert state is None, (state, message)
        assert rows == [["1", "10"]], rows

        # Outer source joins are valid SQL but outside the bounded executor.
        # They must return 0A000 before touching the target.
        outer_setup = [
            "CREATE TABLE merge_outer_target (id INT PRIMARY KEY, val INT);",
            "CREATE TABLE merge_outer_a (id INT, grp INT);",
            "CREATE TABLE merge_outer_b (grp INT, val INT);",
            "INSERT INTO merge_outer_target VALUES (1, 10);",
            "INSERT INTO merge_outer_a VALUES (1, 7);",
        ]
        for sql in outer_setup:
            _, state, message, _, _, _ = query(sql)
            assert state is None, (sql, state, message)
        _, state, _, _, _, _ = query(
            "MERGE INTO merge_outer_target AS dst "
            "USING merge_outer_a AS a LEFT JOIN merge_outer_b AS b "
            "ON a.grp = b.grp ON dst.id = a.id "
            "WHEN MATCHED THEN DELETE;")
        assert state == "0A000", state
        rows, state, message, _, _, _ = query(
            "SELECT id, val FROM merge_outer_target;")
        assert state is None, (state, message)
        assert rows == [["1", "10"]], rows

        check_values_source(runner, client, sock)
        check_integer_candidates(runner, client, sock)
        check_select_source(runner, client, sock)
        check_select_source_rejections(runner, client, sock)
        check_primary_key_targets(runner, client, sock)
        check_insert_actions(runner, client, sock)
        check_update_defaults(runner, client, sock)
        check_row_assignments(runner, client, sock)
        check_query_assignments(runner, client, sock)
        check_heap_key_filter(runner, client, sock)
        check_returning_stars(runner, client, sock)
        check_returning_actions(runner, client, sock)
        check_returning_subqueries(runner, client, sock)
        check_view_sources(runner, client, sock)
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as waiter:
            client.startup(waiter, "alice", "info")
            check_concurrent_actions(runner, client, sock, waiter)
            check_unkeyed_targets(runner, client, sock, waiter)
            check_secondary_index_targets(runner, client, sock, waiter)
        print("[MERGE PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
