#!/usr/bin/env python3
"""Check UNIQUE keys across rows, statements and concurrent transactions."""

import importlib.util
from functools import partial
from pathlib import Path
import select
import socket
import struct

from session_setting_functions_protocol_e2e_test import Wire


def check_reply(runner, sql, messages, tag=None, rows=(), state=None, ready=b"I"):
    actual_rows, actual_state, _, _, actual_tag, _ = runner.decode_wire_result(
        messages, include_types=True)
    assert (actual_state, actual_tag, actual_rows, messages[-1]) == (
        state, tag, [list(row) for row in rows], (b"Z", ready)
    ), (sql, actual_state, actual_tag, actual_rows, messages[-1])


def check_query(client, runner, sock, sql, *args, **kwargs):
    check_reply(runner, sql, client.simple_query(sock, sql), *args, **kwargs)


def check_deferrable_unique_updates(client, runner, sock):
    check = partial(check_query, client, runner, sock)

    declarations = (
        "k int UNIQUE DEFERRABLE INITIALLY IMMEDIATE",
        "k int CONSTRAINT du_inline UNIQUE DEFERRABLE INITIALLY IMMEDIATE",
        "k int, UNIQUE(k) DEFERRABLE INITIALLY IMMEDIATE",
        "k int, CONSTRAINT du_named UNIQUE(k) DEFERRABLE INITIALLY IMMEDIATE",
        "k int, j int DEFAULT 0, CONSTRAINT du_pair UNIQUE(k,j) DEFERRABLE INITIALLY IMMEDIATE",
    )
    for i, declaration in enumerate(declarations):
        table = f"du_{i}"
        check(f"CREATE TABLE {table}(id int PRIMARY KEY,{declaration})", "CREATE TABLE")
        check(f"INSERT INTO {table}(id,k) VALUES(1,1),(2,2)", "INSERT 0 2")
        check(f"UPDATE {table} SET k=3-k RETURNING id,k", "UPDATE 2", (("1", "2"), ("2", "1")))
        check(f"UPDATE {table} SET k=7 RETURNING id,k", state="23505")
        check(f"SELECT id,k FROM {table} ORDER BY id", "SELECT 2", (("1", "2"), ("2", "1")))
        check(f"UPDATE {table} SET k=NULL", "UPDATE 2")
        check(f"SELECT id,k FROM {table} ORDER BY id", "SELECT 2", (("1", None), ("2", None)))

    check("CREATE TABLE du_alter(id int PRIMARY KEY,k int)", "CREATE TABLE")
    check("INSERT INTO du_alter VALUES (1,1),(2,2)", "INSERT 0 2")
    check("ALTER TABLE du_alter ADD CONSTRAINT du_altered UNIQUE(k) DEFERRABLE INITIALLY IMMEDIATE", "ALTER TABLE")
    check("UPDATE du_alter SET k=3-k RETURNING id,k", "UPDATE 2", (("1", "2"), ("2", "1")))

    check('CREATE TABLE du_long(id int PRIMARY KEY,k text COLLATE "C",'
          'CONSTRAINT du_full UNIQUE(k) DEFERRABLE INITIALLY IMMEDIATE)', "CREATE TABLE")
    prefix = "identical-full-prefix-for-"
    left, right = prefix + "left", prefix + "right"
    check(f"INSERT INTO du_long VALUES (1,'{left}'),(2,'{right}')", "INSERT 0 2")
    check(f"UPDATE du_long SET k=CASE id WHEN 1 THEN '{right}' ELSE '{left}' END RETURNING id,k",
          "UPDATE 2", (("1", right), ("2", left)))
    check(f"UPDATE du_long SET k='{left}' RETURNING id,k", state="23505")

    check("CREATE TABLE du_mode(id int PRIMARY KEY,k int,j int DEFAULT 0,"
          "CONSTRAINT du_key UNIQUE(k,j) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    check("INSERT INTO du_mode(id,k) VALUES(1,1),(2,2)", "INSERT 0 2")
    check("BEGIN", "BEGIN", ready=b"T")
    check("SET CONSTRAINTS du_key IMMEDIATE", "SET CONSTRAINTS", ready=b"T")
    check("UPDATE du_mode SET k=3-k RETURNING id,k", "UPDATE 2", (("1", "2"), ("2", "1")), ready=b"T")
    check("SET CONSTRAINTS du_key DEFERRED", "SET CONSTRAINTS", ready=b"T")
    check("SAVEPOINT keep_swap", "SAVEPOINT", ready=b"T")
    check("UPDATE du_mode SET k=9 RETURNING id,k", "UPDATE 2", (("1", "9"), ("2", "9")), ready=b"T")
    check("SET CONSTRAINTS du_key IMMEDIATE", state="23505", ready=b"E")
    check("ROLLBACK TO SAVEPOINT keep_swap", "ROLLBACK", ready=b"T")
    check("SET CONSTRAINTS du_key IMMEDIATE", "SET CONSTRAINTS", ready=b"T")
    check("COMMIT", "COMMIT")
    check("SELECT id,k FROM du_mode ORDER BY id", "SELECT 2", (("1", "2"), ("2", "1")))

    check("BEGIN", "BEGIN", ready=b"T")
    check("UPDATE du_mode SET k=7,j=id", "UPDATE 2", ready=b"T")
    check("SET CONSTRAINTS du_key IMMEDIATE", "SET CONSTRAINTS", ready=b"T")
    check("UPDATE du_mode SET j=0 RETURNING id,k", state="23505", ready=b"E")
    check("ROLLBACK", "ROLLBACK")

    check("BEGIN", "BEGIN", ready=b"T")
    check("INSERT INTO du_mode(id,k) VALUES(3,2) RETURNING id", "INSERT 0 1", (("3",),), ready=b"T")
    check("DELETE FROM du_mode WHERE id=3", "DELETE 1", ready=b"T")
    check("COMMIT", "COMMIT")

    check("BEGIN", "BEGIN", ready=b"T")
    check("UPDATE du_mode SET k=10", "UPDATE 2", ready=b"T")
    check("ALTER TABLE du_mode RENAME TO du_renamed", "ALTER TABLE", ready=b"T")
    check("ALTER TABLE du_renamed RENAME CONSTRAINT du_key TO du_new_key", "ALTER TABLE", ready=b"T")
    check("ALTER TABLE du_renamed RENAME COLUMN k TO code", "ALTER TABLE", ready=b"T")
    check("SET CONSTRAINTS du_new_key IMMEDIATE", state="23505", ready=b"E")
    check("ROLLBACK", "ROLLBACK")
    check("SELECT id,k FROM du_mode ORDER BY id", "SELECT 2", (("1", "2"), ("2", "1")))

    check("BEGIN", "BEGIN", ready=b"T")
    check("UPDATE du_mode SET k=10", "UPDATE 2", ready=b"T")
    check("SAVEPOINT before_drop", "SAVEPOINT", ready=b"T")
    check("ALTER TABLE du_mode DROP CONSTRAINT du_key", state="55006", ready=b"E")
    check("ROLLBACK TO SAVEPOINT before_drop", "ROLLBACK", ready=b"T")
    check("DROP TABLE du_mode", state="55006", ready=b"E")
    check("ROLLBACK TO SAVEPOINT before_drop", "ROLLBACK", ready=b"T")
    check("TRUNCATE du_mode", state="55006", ready=b"E")
    check("ROLLBACK TO SAVEPOINT before_drop", "ROLLBACK", ready=b"T")
    check("COMMIT", state="23505")

    check("BEGIN", "BEGIN", ready=b"T")
    check("INSERT INTO du_mode(id,k) VALUES(3,5)", "INSERT 0 1", ready=b"T")
    check("TRUNCATE du_mode", "TRUNCATE TABLE", ready=b"T")
    check("INSERT INTO du_mode(id,k) VALUES(4,5)", "INSERT 0 1", ready=b"T")
    check("COMMIT", "COMMIT")
    check("SELECT id,k FROM du_mode", "SELECT 1", (("4", "5"),))

    check("CREATE TABLE du_multi(id int PRIMARY KEY,k int,j int,"
          "CONSTRAINT du_k UNIQUE(k) DEFERRABLE INITIALLY IMMEDIATE,"
          "CONSTRAINT du_j UNIQUE(j) DEFERRABLE INITIALLY IMMEDIATE)", "CREATE TABLE")
    check("INSERT INTO du_multi VALUES(1,1,1),(2,2,2)", "INSERT 0 2")
    check("BEGIN", "BEGIN", ready=b"T")
    check("SET CONSTRAINTS du_j DEFERRED", "SET CONSTRAINTS", ready=b"T")
    check("UPDATE du_multi SET k=3-k,j=7", "UPDATE 2", ready=b"T")
    check("SET CONSTRAINTS du_k IMMEDIATE", "SET CONSTRAINTS", ready=b"T")
    check("SET CONSTRAINTS du_j IMMEDIATE", state="23505", ready=b"E")
    check("ROLLBACK", "ROLLBACK")
    check("SELECT id,k,j FROM du_multi ORDER BY id", "SELECT 2", (("1", "1", "1"), ("2", "2", "2")))


def check_immediate_unique_page_reads(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    for key_type, minimum in (("smallint", -32768), ("integer", -2147483648),
                              ("bigint", -9223372036854775808)):
        table = f"unique_page_{key_type}"
        check(f"CREATE TABLE {table}(id int PRIMARY KEY,pad text,k {key_type} UNIQUE)", "CREATE TABLE")
        check(f"INSERT INTO {table} VALUES(1,repeat('a',5000),NULL),"
              f"(2,repeat('b',5000),{minimum}),(3,'',NULL),(4,'',-1)", "INSERT 0 4")
        check(f"UPDATE {table} SET k={minimum} WHERE id=3 RETURNING id,k", state="23505")
        check(f"UPDATE {table} SET k=-1 WHERE id=2 RETURNING id,k", state="23505")
        check(f"UPDATE {table} SET k=0 WHERE id=2 RETURNING id,k", "UPDATE 1", (("2", "0"),))
        check(f"UPDATE {table} SET k={minimum} WHERE id=3 RETURNING id,k",
              "UPDATE 1", (("3", str(minimum)),))
        check(f"SELECT id,k,length(pad) FROM {table} ORDER BY id", "SELECT 4",
              (("1", None, "5000"), ("2", "0", "5000"), ("3", str(minimum), "0"), ("4", "-1", "0")))

    check('CREATE TABLE unique_page_text(id int PRIMARY KEY,k text COLLATE "C" UNIQUE)', "CREATE TABLE")
    check("INSERT INTO unique_page_text VALUES(1,''),(2,NULL),(3,NULL)", "INSERT 0 3")
    check("UPDATE unique_page_text SET k='' WHERE id=2 RETURNING id,k", state="23505")
    check("UPDATE unique_page_text SET k='occupied' WHERE id=1", "UPDATE 1")
    check("UPDATE unique_page_text SET k='' WHERE id=2 RETURNING id,k", "UPDATE 1", (("2", ""),))
    check("SELECT id,k FROM unique_page_text ORDER BY id", "SELECT 3",
          (("1", "occupied"), ("2", ""), ("3", None)))


def check_signed_unique_inserts(client, runner, sock):
    check = partial(check_query, client, runner, sock)
    for key_type, minimum, maximum in (
            ("smallint", -32768, 32767),
            ("integer", -2147483648, 2147483647),
            ("bigint", -9223372036854775808, 9223372036854775807)):
        table = f"unique_inserts_{key_type}"
        check(f"CREATE TABLE {table}(id int PRIMARY KEY,k {key_type} UNIQUE,pad text)", "CREATE TABLE")
        check(f"INSERT INTO {table} VALUES(1,{minimum},repeat('a',5000)),"
              f"(2,NULL,''),(3,{maximum},NULL) RETURNING id,k", "INSERT 0 3",
              (("1", str(minimum)), ("2", None), ("3", str(maximum))))
        check(f"INSERT INTO {table} VALUES(4,{minimum},NULL)", state="23505")
        check(f"INSERT INTO {table} VALUES(4,'+0{maximum}','') ON CONFLICT(k) DO NOTHING RETURNING id",
              "INSERT 0 0")
        check(f"UPDATE {table} SET k=-1 WHERE id=1", "UPDATE 1")
        check(f"INSERT INTO {table} VALUES(4,{minimum},NULL),(5,NULL,'') RETURNING id,k",
              "INSERT 0 2", (("4", str(minimum)), ("5", None)))
        check(f"SELECT id,k FROM {table} ORDER BY id", "SELECT 5",
              (("1", "-1"), ("2", None), ("3", str(maximum)), ("4", str(minimum)), ("5", None)))

    check("CREATE TABLE unique_binary_min(id int PRIMARY KEY,k bigint UNIQUE)", "CREATE TABLE")
    wire = Wire(client, sock)
    sql = "INSERT INTO unique_binary_min VALUES(1,$1),(2,NULL),(3,$2) RETURNING id,k"
    low = (-9223372036854775808).to_bytes(8, "big", signed=True)
    high = (9223372036854775807).to_bytes(8, "big", signed=True)
    messages = wire.exchange(wire.parse(sql, oids=(20, 20)) +
                             wire.bind(arguments=(low, high), result_format=1, input_formats=(1, 1)) +
                             wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    fields = client.row_description_fields(messages)
    assert [(field[0], field[3], field[6]) for field in fields] == [(b"id", 23, 1), (b"k", 20, 1)], fields
    expected = [[ordinal.to_bytes(4, "big"), value] for ordinal, value in enumerate((low, None, high), 1)]
    assert client.data_row_values(messages) == expected and messages[-2:] == [
        (b"C", b"INSERT 0 3\0"), (b"Z", b"I")], messages


def check_concurrent_key_reuse(client, runner, writer_sock, reader_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    writer("CREATE TABLE du_reuse(id int PRIMARY KEY,k int,j int,"
           "CONSTRAINT du_reuse_key UNIQUE(k,j) DEFERRABLE INITIALLY IMMEDIATE)", "CREATE TABLE")
    reuse = "INSERT INTO du_reuse VALUES(2,10,1)"
    seed = "INSERT INTO du_reuse VALUES(1,10,1)"
    contents = "SELECT id,k,j FROM du_reuse ORDER BY id"

    def finish_while_reader_waits(sql, finish, tag=None, state=None, ready=b"I"):
        reader_sock.sendall(client.typed(b"Q", sql.encode() + b"\0"))
        assert not select.select([reader_sock], [], [], 0.15)[0], (
            sql, client.read_until_ready(reader_sock))
        writer(finish, finish)
        check_reply(runner, sql, client.read_until_ready(reader_sock), tag, state=state, ready=ready)

    for sql, action, finish, first_row in (
        ("DELETE FROM du_reuse WHERE id=1", "DELETE 1", "COMMIT", ()),
        ("UPDATE du_reuse SET k=11 WHERE id=1", "UPDATE 1", "ROLLBACK", (("1", "10", "1"),)),
        ("UPDATE du_reuse SET k=NULL WHERE id=1", "UPDATE 1", "COMMIT", (("1", None, "1"),)),
    ):
        writer("TRUNCATE du_reuse", "TRUNCATE TABLE")
        writer(seed, "INSERT 0 1")
        writer("BEGIN", "BEGIN", ready=b"T")
        writer(sql, action, ready=b"T")
        reader("SET lock_timeout='200ms'", "SET")
        reader(reuse, state="55P03")
        reader("INSERT INTO du_reuse VALUES(3,10,2)", "INSERT 0 1")
        reader("SET lock_timeout='4s'", "SET")
        reader("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", ready=b"T")
        reader(contents, "SELECT 2", (("1", "10", "1"), ("3", "10", "2")), ready=b"T")
        if finish == "COMMIT":
            finish_while_reader_waits(reuse, finish, "INSERT 0 1", ready=b"T")
            reader("COMMIT", "COMMIT")
            rows = first_row + (("2", "10", "1"), ("3", "10", "2"))
        else:
            finish_while_reader_waits(reuse, finish, state="23505", ready=b"E")
            reader("ROLLBACK", "ROLLBACK")
            rows = first_row + (("3", "10", "2"),)
        reader(contents, f"SELECT {len(rows)}", rows)

    writer("TRUNCATE du_reuse", "TRUNCATE TABLE")
    writer(seed, "INSERT 0 1")
    writer("BEGIN", "BEGIN", ready=b"T")
    writer("SAVEPOINT before_delete", "SAVEPOINT", ready=b"T")
    writer("DELETE FROM du_reuse WHERE id=1", "DELETE 1", ready=b"T")
    writer("ROLLBACK TO SAVEPOINT before_delete", "ROLLBACK", ready=b"T")
    reader("SET lock_timeout='200ms'", "SET")
    reader(reuse, state="23505")
    writer("DELETE FROM du_reuse WHERE id=1", "DELETE 1", ready=b"T")
    reader("SET lock_timeout='4s'", "SET")
    reader("BEGIN", "BEGIN", ready=b"T")
    reader("SET CONSTRAINTS du_reuse_key DEFERRED", "SET CONSTRAINTS", ready=b"T")
    reader(reuse, "INSERT 0 1", ready=b"T")
    finish_while_reader_waits("SET CONSTRAINTS du_reuse_key IMMEDIATE", "COMMIT",
                              "SET CONSTRAINTS", ready=b"T")
    reader("COMMIT", "COMMIT")
    reader(contents, "SELECT 1", (("2", "10", "1"),))


def check_concurrent_immediate_unique_keys(client, runner, writer_sock, reader_sock):
    writer = partial(check_query, client, runner, writer_sock)
    reader = partial(check_query, client, runner, reader_sock)
    reader("SET lock_timeout='200ms'", "SET")
    for table, declaration in (
        ("immediate_column", "k int UNIQUE,j int DEFAULT 1"),
        ("immediate_pair", "k int,j int DEFAULT 1,CONSTRAINT immediate_key UNIQUE(k,j)"),
        ("immediate_index", "k int,j int DEFAULT 1"),
    ):
        writer(f"CREATE TABLE {table}(id int PRIMARY KEY,{declaration})", "CREATE TABLE")
        if table == "immediate_index":
            writer(f"CREATE UNIQUE INDEX immediate_index_key ON {table}(k)", "CREATE INDEX")

        def seed():
            writer(f"TRUNCATE {table}", "TRUNCATE TABLE")
            writer(f"INSERT INTO {table}(id,k) VALUES(1,10),(2,20)", "INSERT 0 2")

        insert = f"INSERT INTO {table}(id,k) VALUES(4,30)"
        update = f"UPDATE {table} SET k=30 WHERE id=2"
        count = f"SELECT count(*) FROM {table} WHERE k=30"
        for first, tag in ((f"UPDATE {table} SET k=30 WHERE id=1", "UPDATE 1"),
                           (f"INSERT INTO {table}(id,k) VALUES(3,30)", "INSERT 0 1")):
            for competing in (insert, update):
                seed()
                writer("BEGIN", "BEGIN", ready=b"T")
                writer(first, tag, ready=b"T")
                reader("BEGIN", "BEGIN", ready=b"T")
                reader(competing, state="55P03", ready=b"E")
                writer("COMMIT", "COMMIT")
                reader("COMMIT", "ROLLBACK")
                reader(competing, state="23505")
                reader(count, "SELECT 1", (("1",),))

        seed()
        writer("BEGIN", "BEGIN", ready=b"T")
        writer(f"INSERT INTO {table}(id,k) VALUES(3,30)", "INSERT 0 1", ready=b"T")
        reader(update, state="55P03")
        writer("ROLLBACK", "ROLLBACK")
        reader(update, "UPDATE 1")
        reader(count, "SELECT 1", (("1",),))

        seed()
        writer("BEGIN", "BEGIN", ready=b"T")
        writer(f"DELETE FROM {table} WHERE id=1", "DELETE 1", ready=b"T")
        old_key = f"UPDATE {table} SET k=10 WHERE id=2 RETURNING id,k"
        reader(old_key, state="55P03")
        writer("COMMIT", "COMMIT")
        reader(old_key, "UPDATE 1", (("2", "10"),))

    writer("CREATE TABLE immediate_shift(id int PRIMARY KEY,k int UNIQUE)", "CREATE TABLE")
    writer("INSERT INTO immediate_shift VALUES(1,1),(2,2),(3,3)", "INSERT 0 3")
    writer("UPDATE immediate_shift SET k=k-1", "UPDATE 3")
    writer("SELECT k FROM immediate_shift ORDER BY id", "SELECT 3", (("0",), ("1",), ("2",)))


def check_multiple_insert_keys(w, peer):
    from incoming_foreign_key_lock_protocol_e2e_test import wait_then

    w.command("CREATE TABLE grouped_u(id int PRIMARY KEY, a smallint UNIQUE, pad text, b bigint, c int, "
              "d int, e int, CONSTRAINT b_key UNIQUE(b), CONSTRAINT cd_key UNIQUE(c,d), "
              "CONSTRAINT e_key UNIQUE(e))", "CREATE TABLE")
    put = "INSERT INTO grouped_u(id,a,b,c,d,e) VALUES "
    w.command("INSERT INTO grouped_u VALUES (1,-32768,repeat('p',5000),-9223372036854775808,1,2,3)", "INSERT 0 1")
    for values in ("2,-32768,1,1,3,5", "2,32767,-9223372036854775808,1,3,5",
                   "2,32767,1,1,2,5", "2,32767,1,1,3,3"):
        w.query(put + "(" + values + ")", tag=None, state="23505")
    w.command(put + "(2,32767,9223372036854775807,1,3,5),(3,NULL,NULL,1,NULL,6),"
              "(4,NULL,NULL,1,NULL,7)", "INSERT 0 3")
    w.query(put + "(5,1,1,5,1,8),(6,2,2,5,1,9)", tag=None, state="23505")
    w.query("SELECT id FROM grouped_u ORDER BY id", rows=[("1",), ("2",), ("3",), ("4",)], tag="SELECT 4")
    w.command("BEGIN", "BEGIN", b"T")
    w.command(put + "(5,1,1,5,1,8)", "INSERT 0 1", b"T")
    w.command("SAVEPOINT keep", "SAVEPOINT", b"T")
    w.query(put + "(6,2,2,5,1,9)", state="23505", tag=None, ready=b"E")
    w.command("ROLLBACK TO keep", "ROLLBACK", b"T")
    w.command("COMMIT", "COMMIT")

    # A duplicate on an earlier key must not wait on an unrelated later key.
    peer.command("SET lock_timeout='500ms'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command(put + "(6,2,2,6,2,9)", "INSERT 0 1", b"T")
    peer.query(put + "(7,1,3,7,3,9)", tag=None, state="23505")
    peer.query(put + "(7,3,3,7,3,9)", tag=None, state="55P03")
    peer.command("SET lock_timeout='5s'", "SET")
    wait_then(w, peer, put + "(7,3,3,7,3,9)", "ROLLBACK", tag="INSERT 0 1")

    # The conflicting version may disappear, or become visible again.
    for action, result in (("ROLLBACK", {"state": "23505"}), ("COMMIT", {"tag": "INSERT 0 1"})):
        w.command("BEGIN", "BEGIN", b"T")
        w.command("DELETE FROM grouped_u WHERE id=5", "DELETE 1", b"T")
        wait_then(w, peer, put + "(8,4,4,5,1,10)", action, **result)
    w.command("BEGIN", "BEGIN", b"T")
    w.command(put + "(9,5,5,9,4,11)", "INSERT 0 1", b"T")
    wait_then(w, peer, put + "(10,6,6,9,4,12)", "COMMIT", state="23505")
    w.query("SELECT id FROM grouped_u ORDER BY id", tag="SELECT 7",
            rows=[("1",), ("2",), ("3",), ("4",), ("7",), ("8",), ("9",)])
    peer.command("RESET lock_timeout", "RESET")

    # Check the boundaries between integer groups, text and deferred checks.
    w.command("CREATE TABLE mixed_u(a int UNIQUE,b int UNIQUE,t text UNIQUE,c int UNIQUE,d int UNIQUE,"
              "e int CONSTRAINT later UNIQUE DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("INSERT INTO mixed_u VALUES (1,1,'x',1,1,1)", "INSERT 0 1")
    for values in ("2,1,'y',2,2,2", "2,2,'x',2,2,2", "2,2,'y',2,1,2"):
        w.query("INSERT INTO mixed_u VALUES (" + values + ")", tag=None, state="23505")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO mixed_u VALUES (2,2,'y',2,2,1)", "INSERT 0 1", b"T")
    w.query("COMMIT", tag=None, state="23505")
    w.query("SELECT t FROM mixed_u", rows=[("x",)])


def check_duplicate(w, sql, table, constraint, detail, *, schema="public", args=None,
                    ready=b"I", prepared=b""):
    if args is None:
        packets = w.send_statements(sql)
    else:
        parse = b"" if prepared else w.parse(sql)
        packets = w.exchange(parse + w.bind(prepared, arguments=args) + w.execute() + w.packet(b"S"))
        expected = ([] if prepared else [b"1"]) + [b"2", b"E", b"Z"]
        assert [k for k, _ in packets] == expected, (sql, packets)
    check_duplicate_response(w, sql, packets, table, constraint, detail, schema=schema, ready=ready)


def check_duplicate_response(w, sql, packets, table, constraint, detail, *, schema="public", ready=b"I"):
    w.check(sql, packets, tag=None, state="23505", ready=ready)
    check_key_fields(w, sql, packets, table, constraint, detail, schema=schema)


def check_key_fields(w, sql, packets, table, constraint, detail, *, schema="public"):
    payload, = [p for k, p in packets if k == b"E"]
    fields = {k.decode(): v.decode() for k, v in w.client.diagnostic_fields(payload).items()}
    expected = {"C": "23505", "M": f'duplicate key value violates unique constraint "{constraint}"',
                "s": schema, "t": table, "n": constraint,
                "D": None if detail is None else f"Key {detail} already exists."}
    assert {k: fields.get(k) for k in expected} == expected, (sql, fields, expected)


def check_duplicate_fields(w):
    w.command("CREATE TABLE du_diag(id int PRIMARY KEY, a int, b text,"
              " CONSTRAINT du_pair_key UNIQUE(b,a))", "CREATE TABLE")
    w.command("INSERT INTO du_diag VALUES(1,7,'blue')", "INSERT 0 1")
    check_duplicate(w, "INSERT INTO du_diag VALUES(1,7,'blue')", "du_diag", "du_diag_pkey", "(id)=(1)")
    sql = "INSERT INTO du_diag VALUES(2,7,'blue')"
    check_duplicate(w, sql + " ON CONFLICT(id) DO NOTHING", "du_diag", "du_pair_key", "(b, a)=(blue, 7)")
    w.command(sql + " ON CONFLICT(b,a) DO NOTHING", "INSERT 0 0")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("SAVEPOINT before_key", "SAVEPOINT", b"T")
    check_duplicate(w, "INSERT INTO du_diag VALUES(3,9,'safe'),(4,$1,$2)", "du_diag",
                    "du_pair_key", "(b, a)=(blue, 7)", args=(b"007", b"blue"), ready=b"E")
    packets = w.send_statements("SELECT 1")
    w.check("failed transaction", packets, state="25P02", tag=None, ready=b"E")
    payload, = [p for k, p in packets if k == b"E"]
    assert {b"s", b"t", b"n", b"D"}.isdisjoint(w.client.diagnostic_fields(payload)), packets
    w.command("ROLLBACK TO before_key", "ROLLBACK", b"T")
    w.command("COMMIT", "COMMIT")
    w.query("SELECT id FROM du_diag", rows=[("1",)])

    w.command('CREATE SCHEMA "diag__S"', "CREATE SCHEMA")
    w.command('CREATE TABLE "diag__S"."diag__T" ("Code" int DEFAULT 11, '
              'CONSTRAINT "Mixed Key" UNIQUE("Code"))', "CREATE TABLE")
    w.command('SET search_path TO "diag__S",public', "SET")
    w.command('INSERT INTO "diag__T" DEFAULT VALUES', "INSERT 0 1")
    check_duplicate(w, 'INSERT INTO "diag__T" DEFAULT VALUES', "diag__T", "Mixed Key",
                    '("Code")=(11)', schema="diag__S")
    w.command("RESET search_path", "RESET")

    w.command("CREATE TABLE du_idx(x int, y int, z int)", "CREATE TABLE")
    w.command("CREATE UNIQUE INDEX du_single ON du_idx(x)", "CREATE INDEX")
    w.command("CREATE UNIQUE INDEX du_partial ON du_idx(z,y) WHERE y>0", "CREATE INDEX")
    w.command("INSERT INTO du_idx VALUES(1,2,3)", "INSERT 0 1")
    check_duplicate(w, "INSERT INTO du_idx VALUES(1,0,0)", "du_idx", "du_single", "(x)=(1)")
    check_duplicate(w, "INSERT INTO du_idx VALUES(2,2,3)", "du_idx", "du_partial", "(z, y)=(3, 2)")

    w.command("CREATE TABLE du_combo(a int,b boolean, CONSTRAINT du_combo_pk PRIMARY KEY(b,a))",
              "CREATE TABLE")
    w.command("INSERT INTO du_combo VALUES(1,true)", "INSERT 0 1")
    for stmt in ("INSERT INTO du_combo SELECT 1,true",
                 "WITH ins AS (INSERT INTO du_combo VALUES(1,true) RETURNING *) SELECT * FROM ins",
                 "MERGE INTO du_combo USING (VALUES(1)) AS src(i) ON false "
                 "WHEN NOT MATCHED THEN INSERT VALUES(src.i,true)"):
        check_duplicate(w, stmt, "du_combo", "du_combo_pk", "(b, a)=(t, 1)")
    w.command("CREATE TABLE du_gen(a int, b int GENERATED ALWAYS AS (a+1) STORED UNIQUE)",
              "CREATE TABLE")
    check_duplicate(w, "INSERT INTO du_gen(a) VALUES(1),(1)", "du_gen", "du_gen_b_key", "(b)=(2)")
    w.query("SELECT * FROM du_gen", tag="SELECT 0")

    def constraint_identity(name):
        sql = "SELECT oid FROM pg_constraint WHERE conrelid='du_gen'::regclass AND conname='" + name + "'"
        packets = w.send_statements(sql)
        (value,), = w.client.data_row_values(packets)
        w.check(sql, packets, rows=[(value.decode(),)])
        return value

    identity = constraint_identity("du_gen_b_key")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("ALTER TABLE du_gen RENAME CONSTRAINT du_gen_b_key TO du_rollback_key", "ALTER TABLE", b"T")
    w.command("ROLLBACK", "ROLLBACK")
    assert constraint_identity("du_gen_b_key") == identity
    w.command("ALTER TABLE du_gen RENAME CONSTRAINT du_gen_b_key TO du_renamed_key", "ALTER TABLE")
    assert constraint_identity("du_renamed_key") == identity
    w.command("INSERT INTO du_gen(a) VALUES(2)", "INSERT 0 1")
    check_duplicate(w, "INSERT INTO du_gen(a) VALUES(2)", "du_gen", "du_renamed_key", "(b)=(3)")

    w.command("CREATE FUNCTION du_adjust() RETURNS trigger LANGUAGE plpgsql AS $$ "
              "BEGIN NEW.a := NEW.a + 5; RETURN NEW; END $$", "CREATE FUNCTION")
    w.command("CREATE TRIGGER du_adjust BEFORE INSERT ON du_gen FOR EACH ROW "
              "EXECUTE FUNCTION du_adjust()", "CREATE TRIGGER")
    check_duplicate(w, "INSERT INTO du_gen(a) VALUES(-3)", "du_gen", "du_renamed_key", "(b)=(3)")
    w.command("ALTER TABLE du_gen DROP CONSTRAINT du_renamed_key", "ALTER TABLE")
    w.command("INSERT INTO du_gen(a) VALUES(-3)", "INSERT 0 1")

    w.command("CREATE TEMP TABLE du_temp(id int PRIMARY KEY, k int UNIQUE)", "CREATE TABLE")
    w.command("INSERT INTO du_temp VALUES(1,2)", "INSERT 0 1")
    schema_sql = "SELECT nspname FROM pg_namespace WHERE oid=pg_my_temp_schema()"
    packets = w.send_statements(schema_sql)
    (temp_name,), = w.client.data_row_values(packets)
    w.check(schema_sql, packets, rows=[(temp_name.decode(),)])
    assert temp_name.startswith(b"pg_temp_")
    check_duplicate(w, "INSERT INTO du_temp VALUES(1,3)", "du_temp", "du_temp_pkey",
                    "(id)=(1)", schema=temp_name.decode())
    check_duplicate(w, "INSERT INTO du_temp VALUES(2,2)", "du_temp", "du_temp_k_key",
                    "(k)=(2)", schema=temp_name.decode(), args=())

    # All key columns must be readable. A row security policy still hides
    # the detail when both column grants are present.
    w.command("CREATE ROLE du_writer", "CREATE ROLE")
    w.command("GRANT INSERT ON du_diag TO du_writer", "GRANT")
    prepared = b"insert_as_owner"
    packets = w.exchange(w.parse(sql, prepared) + w.packet(b"S"))
    assert packets == [(b"1", b""), (b"Z", b"I")], packets
    for grant, detail in ((None, None), ("a", None), ("b", "(b, a)=(blue, 7)")):
        if grant:
            w.command(f"GRANT SELECT ({grant}) ON du_diag TO du_writer", "GRANT")
        w.command("SET ROLE du_writer", "SET")
        check_duplicate(w, sql, "du_diag", "du_pair_key", detail)
        check_duplicate(w, sql, "du_diag", "du_pair_key", detail, args=(), prepared=prepared)
        w.command("RESET ROLE", "RESET")
    w.command("REVOKE SELECT (b) ON du_diag FROM du_writer", "REVOKE")
    w.command("SET ROLE du_writer", "SET")
    check_duplicate(w, sql, "du_diag", "du_pair_key", None, args=(), prepared=prepared)
    w.command("RESET ROLE", "RESET")
    w.command("GRANT SELECT ON du_diag TO du_writer", "GRANT")
    w.command("ALTER TABLE du_diag ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    w.command("CREATE POLICY du_write ON du_diag FOR INSERT TO du_writer WITH CHECK (true)", "CREATE POLICY")
    w.command("SET ROLE du_writer", "SET")
    check_duplicate(w, sql, "du_diag", "du_pair_key", None, args=(), prepared=prepared)
    w.command("RESET ROLE", "RESET")


def check_write_errors(w):
    def copy_error(table, data, constraint, detail, *, options=""):
        sql = f"COPY {table} FROM STDIN" + options
        w.sock.sendall(w.packet(b"Q", sql.encode() + b"\0"))
        reply = w.client.read_message(w.sock)
        assert reply[0] == b"G", (sql, reply)
        mid = len(data) // 2
        packets = w.exchange(w.packet(b"d", data[:mid]) + w.packet(b"d", data[mid:]) + w.packet(b"c"))
        check_duplicate_response(w, sql, packets, table, constraint, detail)

    w.command("CREATE TABLE du_write(id int PRIMARY KEY, a int, b text, "
              "CONSTRAINT du_ba UNIQUE(b,a))", "CREATE TABLE")
    w.command("INSERT INTO du_write VALUES(1,7,'blue'),(2,8,'red')", "INSERT 0 2")
    check_duplicate(w, "UPDATE du_write SET id=1 WHERE id=2", "du_write", "du_write_pkey", "(id)=(1)")
    check_duplicate(w, "UPDATE du_write SET a=$1,b=$2 WHERE id=2", "du_write",
                    "du_ba", "(b, a)=(blue, 7)", args=(b"7", b"blue"))
    check_duplicate(w, "INSERT INTO du_write VALUES(2,7,'blue') ON CONFLICT(id) "
                    "DO UPDATE SET a=7,b='blue'", "du_write", "du_ba", "(b, a)=(blue, 7)")
    copy_error("du_write", b"3,0,ok\n4,7,blue\n", "du_ba", "(b, a)=(blue, 7)", options=" (FORMAT csv)")
    w.query("SELECT * FROM du_write ORDER BY id", tag="SELECT 2",
            rows=[("1", "7", "blue"), ("2", "8", "red")])

    w.command("CREATE TABLE du_import(k bigint PRIMARY KEY)", "CREATE TABLE")
    w.command("INSERT INTO du_import VALUES(-9)", "INSERT 0 1")
    # A buffered duplicate can be a previous row in this very batch, or
    # a committed key. It need not be the last row in the final frame.
    for value in (-9, 2):
        copy_error("du_import", f"1\n2\n{value}\n8\n".encode(), "du_import_pkey", f"(k)=({value})")
        w.query("SELECT k FROM du_import", rows=[("-9",)])

    binary = (b"PGCOPY\n\xff\r\n\0" + bytes(8) +
              b"".join(struct.pack("!hiq", 1, 8, n) for n in (8, -12, -12, 6)) + b"\xff\xff")
    copy_error("du_import", binary, "du_import_pkey", "(k)=(-12)", options=" (FORMAT binary)")
    w.query("SELECT k FROM du_import", rows=[("-9",)])

    w.command("CREATE TABLE du_edit(a int, b int, c int)", "CREATE TABLE")
    w.command("CREATE UNIQUE INDEX du_column ON du_edit(a)", "CREATE INDEX")
    w.command("CREATE UNIQUE INDEX du_filtered ON du_edit(c,b) WHERE b>0", "CREATE INDEX")
    w.command("INSERT INTO du_edit VALUES(1,2,3),(2,0,3)", "INSERT 0 2")
    check_duplicate(w, "UPDATE du_edit SET a=1 WHERE a=2", "du_edit", "du_column", "(a)=(1)")
    check_duplicate(w, "UPDATE du_edit SET b=2 WHERE a=2", "du_edit", "du_filtered", "(c, b)=(3, 2)")
    w.query("SELECT * FROM du_edit ORDER BY a", tag="SELECT 2", rows=[("1", "2", "3"), ("2", "0", "3")])

    w.command("CREATE TABLE du_pending(k int, v int, "
              "CONSTRAINT du_later UNIQUE(v,k) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    w.command("INSERT INTO du_pending VALUES(1,2)", "INSERT 0 1")
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO du_pending VALUES(3,4),(1,2),(5,6)", "INSERT 0 3", b"T")
    w.command("SAVEPOINT before_check", "SAVEPOINT", b"T")
    check_duplicate(w, "SET CONSTRAINTS du_later IMMEDIATE", "du_pending", "du_later",
                    "(v, k)=(2, 1)", ready=b"E")
    w.command("ROLLBACK TO before_check", "ROLLBACK", b"T")
    check_duplicate(w, "COMMIT", "du_pending", "du_later", "(v, k)=(2, 1)")
    copy_error("du_pending", b"8\t9\n8\t9\n", "du_later", "(v, k)=(9, 8)")
    w.query("SELECT * FROM du_pending", rows=[("1", "2")])

    # A deferred violation can occur after the extended Execute has already
    # returned its row and CommandComplete. Sync must report the same key.
    sql = "INSERT INTO du_pending VALUES(1,2) RETURNING k"
    for extended in (False, True):
        if extended:
            packets = w.exchange(w.parse(sql) + w.bind() + w.describe_portal() +
                                 w.execute() + w.packet(b"S"))
            assert [k for k, _ in packets] == [b"1", b"2", b"T", b"D", b"C", b"E", b"Z"], packets
        else:
            packets = w.send_statements(sql)
            assert [k for k, _ in packets] == [b"T", b"D", b"E", b"Z"], packets
        assert packets[-1] == (b"Z", b"I") and w.client.data_row_values(packets) == [[b"1"]], packets
        check_key_fields(w, sql, packets, "du_pending", "du_later", "(v, k)=(2, 1)")
        w.query("SELECT * FROM du_pending", rows=[("1", "2")])

    w.command("CREATE ROLE du_writeonly", "CREATE ROLE")
    w.command("GRANT INSERT, UPDATE ON du_write TO du_writeonly", "GRANT")
    w.command("GRANT INSERT ON du_pending TO du_writeonly", "GRANT")
    w.command("SET ROLE du_writeonly", "SET")
    check_duplicate(w, "UPDATE du_write SET a=7,b='blue'", "du_write", "du_ba", None)
    copy_error("du_write", b"3\t7\tblue\n", "du_ba", None)
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO du_pending VALUES(1,2)", "INSERT 0 1", b"T")
    check_duplicate(w, "COMMIT", "du_pending", "du_later", None)
    w.command("RESET ROLE", "RESET")

    # A deferred check must use the role of the original write. Two
    # successive rows of the same key definition may have different writers.
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO du_pending VALUES(8,9)", "INSERT 0 1", b"T")
    w.command("SET ROLE du_writeonly", "SET", b"T")
    w.command("INSERT INTO du_pending VALUES(1,2)", "INSERT 0 1", b"T")
    w.command("RESET ROLE", "RESET", b"T")
    check_duplicate(w, "COMMIT", "du_pending", "du_later", None)
    w.command("BEGIN", "BEGIN", b"T")
    w.command("INSERT INTO du_pending VALUES(1,2)", "INSERT 0 1", b"T")
    w.command("SET ROLE du_writeonly", "SET", b"T")
    check_duplicate(w, "SET CONSTRAINTS du_later IMMEDIATE", "du_pending", "du_later",
                    "(v, k)=(2, 1)", ready=b"E")
    w.command("ROLLBACK", "ROLLBACK")
    w.command("RESET ROLE", "RESET")
    w.query("SELECT * FROM du_pending", rows=[("1", "2")])

    w.command("GRANT SELECT ON du_write TO du_writeonly", "GRANT")
    w.command("ALTER TABLE du_write ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    w.command("CREATE POLICY du_readwrite ON du_write TO du_writeonly USING (true) WITH CHECK (true)",
              "CREATE POLICY")
    w.command("SET ROLE du_writeonly", "SET")
    check_duplicate(w, "UPDATE du_write SET a=7,b='blue' WHERE id=2", "du_write", "du_ba", None, args=())
    w.command("RESET ROLE", "RESET")
    check_duplicate(w, "UPDATE du_write SET a=7,b='blue' WHERE id=2", "du_write",
                    "du_ba", "(b, a)=(blue, 7)")


def check_wide_insert_keys(w, peer):
    from incoming_foreign_key_lock_protocol_e2e_test import wait_then

    columns = ",".join(f"k{i} int CONSTRAINT key_{i} UNIQUE" for i in range(1, 43))
    w.command(f"CREATE TABLE wide_u(id int PRIMARY KEY,{columns})", "CREATE TABLE")

    def insert(row, overrides=None):
        overrides = overrides or {}
        data = ",".join(str(overrides.get(i, row)) for i in range(1, 43))
        return f"INSERT INTO wide_u VALUES ({row},{data})"

    w.command(insert(1), "INSERT 0 1")
    for pos in (1, 8, 9, 40, 41, 42):
        for args in (None, ()):
            check_duplicate(w, insert(2, {pos: 1}), "wide_u", f"key_{pos}", f"(k{pos})=(1)", args=args)
    w.command(insert(2, {1: "NULL", 9: "NULL"}), "INSERT 0 1")
    w.query(insert(3, {1: "NULL", 9: "NULL", 42: 2}), tag=None, state="23505")

    # A busy key must not hide an earlier duplicate in a different group.
    peer.command("SET lock_timeout='500ms'", "SET")
    w.command("BEGIN", "BEGIN", b"T")
    w.command(insert(3), "INSERT 0 1", b"T")
    for pos in (1, 8, 9, 40):
        peer.query(insert(4, {pos: 1, 42: 3}), tag=None, state="23505")
    peer.query(insert(4, {42: 3}), tag=None, state="55P03")
    peer.command("SET lock_timeout='5s'", "SET")
    wait_then(w, peer, insert(4, {42: 3}), "ROLLBACK", tag="INSERT 0 1")

    # While the peer waits for an early key, move the conflict to the last
    # group. The peer must see the committed change before accepting its row.
    w.command("BEGIN", "BEGIN", b"T")
    w.command(insert(5), "INSERT 0 1", b"T")
    sql = insert(6, {8: 5})
    peer.sock.sendall(peer.packet(b"Q", sql.encode() + b"\0"))
    assert not select.select([peer.sock], [], [], 0.15)[0], sql
    w.command("UPDATE wide_u SET k8=50, k42=6 WHERE id=5", "UPDATE 1", b"T")
    w.command("COMMIT", "COMMIT")
    peer.check(sql, peer.client.read_until_ready(peer.sock), tag=None, state="23505")
    peer.command("RESET lock_timeout", "RESET")
    w.query("SELECT id,k8,k42 FROM wide_u ORDER BY id", tag="SELECT 4",
            rows=[("1", "1", "1"), ("2", "2", "2"), ("4", "4", "3"), ("5", "50", "6")])


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "unique_batch_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    sock = server["sock"]

    def query(sql):
        return runner.decode_wire_result(
            client.simple_query(sock, sql), include_types=True)

    def ok(sql):
        result = query(sql)
        assert result[1] is None, (sql, result[1], result[2])
        return result

    try:
        for sql in [
            "CREATE TABLE batch_unique_wire "
            "(id INT PRIMARY KEY, tag TEXT UNIQUE);",
            "INSERT INTO batch_unique_wire VALUES (1, 'a'), (2, 'b');",
        ]:
            ok(sql)

        _, state, _, _, _, _ = query(
            "UPDATE batch_unique_wire SET tag = 'same';")
        assert state == "23505", state
        rows, state, message, _, _, _ = query(
            "SELECT id, tag FROM batch_unique_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "a"], ["2", "b"]], rows

        # Row-dependent UPDATE ... FROM uses the same storage constraint
        # path; two distinct source rows cannot create the same final key.
        for sql in [
            "CREATE TABLE batch_source_wire (id INT, tag TEXT);",
            "INSERT INTO batch_source_wire VALUES (1, 'from'), (2, 'from');",
        ]:
            ok(sql)
        _, state, _, _, _, _ = query(
            "UPDATE batch_unique_wire AS dst SET tag = src.tag "
            "FROM batch_source_wire AS src WHERE dst.id = src.id;")
        assert state == "23505", state
        rows, state, message, _, _, _ = query(
            "SELECT id, tag FROM batch_unique_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "a"], ["2", "b"]], rows

        for sql in [
            "CREATE TABLE batch_composite_wire "
            "(id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b));",
            "INSERT INTO batch_composite_wire VALUES (1, 7, 10), (2, 7, 20);",
        ]:
            ok(sql)
        _, state, _, _, _, _ = query(
            "UPDATE batch_composite_wire SET b = 30;")
        assert state == "23505", state
        rows, state, message, _, _, _ = query(
            "SELECT id, b FROM batch_composite_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "10"], ["2", "20"]], rows

        for sql in [
            "CREATE TABLE batch_index_wire (id INT PRIMARY KEY, tag TEXT);",
            "CREATE UNIQUE INDEX batch_index_wire_tag_key "
            "ON batch_index_wire (tag);",
            "INSERT INTO batch_index_wire VALUES (1, 'x'), (2, 'y');",
        ]:
            ok(sql)
        _, state, _, _, _, _ = query(
            "UPDATE batch_index_wire SET tag = 'z';")
        assert state == "23505", state
        rows, state, message, _, _, _ = query(
            "SELECT id, tag FROM batch_index_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "x"], ["2", "y"]], rows

        # Ordinary UNIQUE keeps NULLS DISTINCT behavior.
        _, state, message, _, command_tag, _ = query(
            "UPDATE batch_unique_wire SET tag = NULL;")
        assert state is None, (state, message)
        assert command_tag == "UPDATE 2", command_tag
        rows, state, message, _, _, _ = query(
            "SELECT id, tag FROM batch_unique_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", None], ["2", None]], rows

        # An error inside a user transaction rolls back the UPDATE's partial
        # work. Rolling back to the user's savepoint preserves earlier work.
        ok("BEGIN;")
        ok("INSERT INTO batch_index_wire VALUES (9, 'prior');")
        ok("SAVEPOINT keep_prior;")
        _, state, _, _, _, _ = query(
            "UPDATE batch_index_wire SET tag = 'collision';")
        assert state == "23505", state
        ok("ROLLBACK TO SAVEPOINT keep_prior;")
        ok("COMMIT;")
        rows, state, message, _, _, _ = query(
            "SELECT id, tag FROM batch_index_wire ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1", "x"], ["2", "y"], ["9", "prior"]], rows

        check_immediate_unique_page_reads(client, runner, sock)
        check_signed_unique_inserts(client, runner, sock)
        check_deferrable_unique_updates(client, runner, sock)
        with socket.create_connection(("127.0.0.1", server["port"]), timeout=runner.wire_timeout()) as peer:
            client.startup(peer, "alice", "info")
            check_concurrent_key_reuse(client, runner, sock, peer)
            check_concurrent_immediate_unique_keys(client, runner, sock, peer)
            check_multiple_insert_keys(Wire(client, sock), Wire(client, peer))
            check_wide_insert_keys(Wire(client, sock), Wire(client, peer))
        check_duplicate_fields(Wire(client, sock))
        check_write_errors(Wire(client, sock))
        print("[UNIQUE UPDATE BATCH PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
