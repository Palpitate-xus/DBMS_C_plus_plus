#!/usr/bin/env python3
"""Check actual pg_attrdef data, its SQL output and wire descriptions."""

import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


SETUP = (
    "CREATE SCHEMA expression_probe",
    "CREATE TABLE expression_probe.target(id integer)",
    "CREATE TABLE expression_probe.defaults("
    "n integer DEFAULT 7, negative integer DEFAULT -2147483648, "
    "big bigint DEFAULT 9223372036854775807, flag boolean DEFAULT false, "
    "label text DEFAULT 'a''bc', empty text DEFAULT '', "
    "target regclass DEFAULT 'expression_probe.target', "
    "array_target regclass[] DEFAULT '{expression_probe.target,NULL}', "
    "no_default integer, explicit_null integer DEFAULT NULL)",
)
OWNER = "'expression_probe.defaults'::regclass"
DEFAULTS = (
    "SELECT d.adnum, d.adbin, pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS pretty "
    "FROM pg_catalog.pg_attrdef d WHERE d.adrelid=" + OWNER + " ORDER BY d.adnum"
)
TEXT = (
    "SELECT d.adnum, pg_catalog.pg_get_expr(d.adbin,d.adrelid,true) AS pretty "
    "FROM pg_catalog.pg_attrdef d WHERE d.adrelid=" + OWNER + " AND d.adnum>0 ORDER BY d.adnum"
)


def node(type_oid, length, datum, collation=0):
    by_value = length > 0
    encoded = " ".join(str(byte - 256 if byte >= 128 else byte) for byte in datum)
    return (f"{{CONST :consttype {type_oid} :consttypmod -1 :constcollid {collation} "
            f":constlen {length} :constbyval {str(by_value).lower()} "
            f":constisnull false :location -1 :constvalue {length if by_value else len(datum)} [ {encoded} ]}}")


def varlena(value):
    return struct.pack("=I", (len(value) + 4) << 2) + value


def check_default_inputs(wire):
    table = "expression_probe.checked"
    wire.command(f"CREATE TABLE {table}(k int PRIMARY KEY, n int DEFAULT (3+4), "
                 "g int GENERATED ALWAYS AS (k+n) STORED, CHECK (k>0))", "CREATE TABLE")
    for default in ("k", '"current_user"', "CASE WHEN false THEN abs(k) ELSE 7 END",
                    "(SELECT 7)", "CASE WHEN true THEN 7 ELSE (SELECT 1/0) END"):
        wire.query(f"ALTER TABLE {table} ALTER COLUMN n SET DEFAULT {default}", state="0A000", tag=None)
    wire.query(f"ALTER TABLE {table} ADD COLUMN extra integer DEFAULT k", state="0A000", tag=None)
    frames = wire.send_statements(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS n unknown_type DEFAULT k")
    assert b"".join(kind for kind, _ in frames) == b"NCZ", frames
    notice = wire.client.diagnostic_fields(frames[0][1])
    assert (notice[b"C"], notice[b"M"]) == (b"42701", b'column "n" of relation "checked" already exists, skipping')
    wire.query(f"ALTER TABLE {table} ALTER COLUMN ctid SET DEFAULT k", state="0A000", tag=None)
    wire.query(f"ALTER TABLE {table} ALTER COLUMN missing SET DEFAULT k", state="42703", tag=None)
    wire.query(f"INSERT INTO {table}(k) VALUES(2) RETURNING *", tag="INSERT 0 1", rows=[("2", "7", "9")])
    wire.command("BEGIN", "BEGIN", ready=b"T")
    wire.command("SAVEPOINT prior", "SAVEPOINT", ready=b"T")
    wire.query("CREATE TABLE expression_probe.reused(id serial, n int DEFAULT id)",
               state="0A000", tag=None, ready=b"E")
    wire.command("ROLLBACK TO prior", "ROLLBACK", ready=b"T")
    wire.command("CREATE TABLE expression_probe.reused(id serial, n int DEFAULT (5+1))",
                 "CREATE TABLE", ready=b"T")
    wire.query("INSERT INTO expression_probe.reused DEFAULT VALUES RETURNING id,n",
               rows=[("1", "6")], tag="INSERT 0 1", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")

    wire.command("CREATE TEMP TABLE guarded(id int GENERATED ALWAYS AS IDENTITY, k int DEFAULT 5, "
                 "g int GENERATED ALWAYS AS (k+1) STORED)", "CREATE TABLE")
    for column in ("id", "g"):
        for action in ("SET DEFAULT k", "DROP DEFAULT"):
            wire.query(f"ALTER TABLE guarded ALTER COLUMN {column} {action}", state="42601", tag=None)
    wire.query("ALTER TABLE guarded ALTER COLUMN k SET DEFAULT k", state="0A000", tag=None)
    wire.query("INSERT INTO guarded DEFAULT VALUES RETURNING *", rows=[("1", "5", "6")], tag="INSERT 0 1")
    wire.command("ALTER TABLE guarded ALTER COLUMN k SET DEFAULT (5+3)", "ALTER TABLE")
    wire.query("INSERT INTO guarded DEFAULT VALUES RETURNING *", rows=[("2", "8", "9")], tag="INSERT 0 1")
    wire.command("ALTER TABLE guarded ALTER COLUMN k DROP DEFAULT", "ALTER TABLE")
    wire.query("INSERT INTO guarded DEFAULT VALUES RETURNING *", rows=[("3", None, None)], tag="INSERT 0 1")


def check_default_functions(wire):
    wire.command("CREATE TABLE expression_probe.function_default(k int, v int DEFAULT 7)", "CREATE TABLE")
    for extended in (False, True):
        check = Wire(wire.client, wire.sock, extended)
        for expression, state in (
            ("pg_catalog.count(*)", "42803"),
            ("CASE WHEN false THEN sum(1) ELSE 8 END", "42803"),
            ("sum(k)", "0A000"),
            ("sum(1) OVER (PARTITION BY k)", "42P20"),
            ("row_number() OVER (ORDER BY k)", "42P20"),
            ("row_number()", "42809"),
            ("abs(1) OVER ()", "42809"),
            ("abs(generate_series(1, 2))", "0A000"),
            ("unnest(ARRAY[1, 2])", "0A000"),
            ("sum(1, 2)", "42883"),
            ("array_agg(1)", "42803"),
            ("string_agg('a', ',')", "42803"),
            ("bit_xor(1)", "42803"),
            ("generate_subscripts(ARRAY[1,2], 1)", "0A000"),
            ("generate_subscripts(ARRAY[1], 'bad index')", "22P02"),
            ("count(*) FILTER (WHERE 1)", "42804"),
            ('"SUM"(1)', "42883"),
            ("expression_probe.absent(1)", "42883"),
        ):
            check.query("ALTER TABLE expression_probe.function_default ALTER COLUMN v SET DEFAULT " + expression,
                        state=state, tag=None)
        check.query("INSERT INTO expression_probe.function_default(k) VALUES (4) RETURNING v",
                    rows=[("7",)], tag="INSERT 0 1")
    wire.command("BEGIN", "BEGIN", ready=b"T")
    wire.command("SAVEPOINT before_add", "SAVEPOINT", ready=b"T")
    wire.query("ALTER TABLE expression_probe.function_default ADD COLUMN id serial, "
               "ADD COLUMN total int DEFAULT sum(1)", state="42803", ready=b"E", tag=None)
    wire.command("ROLLBACK TO before_add", "ROLLBACK", ready=b"T")
    wire.command("ALTER TABLE expression_probe.function_default ADD COLUMN id serial", "ALTER TABLE", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("CREATE FUNCTION expression_probe.sum(x integer) RETURNS integer "
                 "LANGUAGE SQL IMMUTABLE AS 'SELECT x + 3'", "CREATE FUNCTION")
    wire.command("BEGIN", "BEGIN", ready=b"T")
    wire.command("SET LOCAL search_path TO pg_catalog, expression_probe", "SET", ready=b"T")
    wire.command("SAVEPOINT before_default", "SAVEPOINT", ready=b"T")
    wire.query("ALTER TABLE expression_probe.function_default ALTER COLUMN v SET DEFAULT sum(4)",
               state="42803", tag=None, ready=b"E")
    wire.command("ROLLBACK TO before_default", "ROLLBACK", ready=b"T")
    wire.command("SET LOCAL search_path TO expression_probe, pg_catalog", "SET", ready=b"T")
    wire.command("ALTER TABLE expression_probe.function_default ALTER COLUMN v SET DEFAULT sum(4)",
                 "ALTER TABLE", ready=b"T")
    wire.query("INSERT INTO expression_probe.function_default(k) VALUES (5) RETURNING v",
               rows=[("7",)], tag="INSERT 0 1", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.command("ALTER TABLE expression_probe.function_default ALTER COLUMN v SET DEFAULT expression_probe.sum(4)",
                 "ALTER TABLE")
    wire.query("INSERT INTO expression_probe.function_default(k) VALUES (5) RETURNING v",
               rows=[("7",)], tag="INSERT 0 1")


def check_default_recovery(review, wire):
    def restart():
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
        return Wire(review.client, review.sock, True)

    wire.command("CREATE TABLE parcels(id integer, zone integer DEFAULT 2, fee integer DEFAULT 3)",
                 "CREATE TABLE")
    query = ("SELECT adnum, pg_get_expr(adbin,adrelid) FROM pg_attrdef "
             "WHERE adrelid='parcels'::regclass ORDER BY adnum")
    wire.query(query, rows=[("2", "2"), ("3", "3")], tag="SELECT 2")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("ALTER TABLE parcels ALTER COLUMN zone SET DEFAULT 21", "ALTER TABLE", b"T")
    wire.command("ALTER TABLE parcels ALTER COLUMN fee SET DEFAULT 31", "ALTER TABLE", b"T")
    wire.command("COMMIT", "COMMIT")
    wire = restart()
    committed = [("2", "21"), ("3", "31")]
    wire.query(query, rows=committed, tag="SELECT 2")

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("ALTER TABLE parcels ALTER COLUMN zone SET DEFAULT 22", "ALTER TABLE", b"T")
    wire.command("SAVEPOINT prior", "SAVEPOINT", b"T")
    wire.command("ALTER TABLE parcels DROP COLUMN fee", "ALTER TABLE", b"T")
    wire.query(query, rows=[("2", "22")], ready=b"T")
    wire = restart()
    wire.query(query, rows=committed, tag="SELECT 2")
    wire.command("ALTER TABLE parcels DROP COLUMN zone", "ALTER TABLE")
    wire = restart()
    wire.query(query, rows=[("3", "31")])
    wire.query("INSERT INTO parcels(id) VALUES (1) RETURNING id,fee", rows=[("1", "31")], tag="INSERT 0 1")


def main():
    review = Review("COLUMN_DEFAULT_EXPRESSION_PROTOCOL")
    client, sock = review.client, review.sock
    wire = Wire(client, sock)
    owns_schema = False
    try:
        wire.command(SETUP[0], "CREATE SCHEMA")
        owns_schema = True
        check_default_inputs(wire)
        check_default_functions(wire)
        for sql in SETUP[1:]:
            wire.command(sql, "CREATE TABLE")
        # An unencoded expression on another row must not poison a query for
        # a genuine constant, or the identity-only catalog projection.
        wire.command("CREATE TABLE expression_probe.computed(id integer DEFAULT 1+2)", "CREATE TABLE")
        # The two quoted names decode to different physical columns. Each
        # expression must bind its own inputs, including repeated references.
        wire.command('CREATE TABLE expression_probe.inputs('
                     '"*" int DEFAULT (3+4), """*""" int, '
                     'total int GENERATED ALWAYS AS ("*"+2*"""*"""+"*") STORED, '
                     'CHECK ("""*""" > "*"))', "CREATE TABLE")
        wire.query('INSERT INTO expression_probe.inputs ("""*""") VALUES (10) RETURNING *',
                   rows=[("7", "10", "34")], tag="INSERT 0 1")
        wire.query('UPDATE expression_probe.inputs SET "*"=3 RETURNING *',
                   rows=[("3", "10", "26")], tag="UPDATE 1")
        wire.query('UPDATE expression_probe.inputs SET """*"""=2', state="23514", tag=None)
        for extended in (False, True):
            Wire(client, sock, extended).query('SELECT * FROM expression_probe.inputs',
                                               rows=[("3", "10", "26")])
        lookup = wire.send_statements("SELECT 'expression_probe.target'::regclass::oid AS id")
        target = int(client.data_row_values(lookup)[0][0])
        # Read both rows back through INSERT. Explicit input cells, a quoted
        # string, NULL and the referenced relation must retain their identities.
        constants = ("7", "-2147483648", "9223372036854775807", "f", "a'bc", "")
        wire.query("INSERT INTO expression_probe.defaults(no_default) VALUES(41),(NULL) "
                   "RETURNING n,negative,big,flag,label,empty,no_default,explicit_null,target::oid",
                   rows=[(*constants, "41", None, str(target)), (*constants, None, None, str(target))],
                   tag="INSERT 0 2")
        metadata = [
            (23, 4, struct.pack("=q", 7), 0, "7"),
            (23, 4, struct.pack("=q", -2147483648), 0, "'-2147483648'::integer"),
            (20, 8, struct.pack("=q", 9223372036854775807), 0, "'9223372036854775807'::bigint"),
            (16, 1, struct.pack("=q", 0), 0, "false"),
            (25, -1, varlena(b"a'bc"), 100, "'a''bc'::text"),
            (25, -1, varlena(b""), 100, "''::text"),
            (2205, 4, struct.pack("=Q", target), 0, "'expression_probe.target'::regclass"),
            (2210, -1, varlena(struct.pack("=iiiiiiiI", 1, 32, 2205, 2, 1, 1, 0, target)),
             0, "'{expression_probe.target,NULL}'::regclass[]"),
        ]
        raw = [(str(i), node(oid, length, datum, collation), display)
               for i, (oid, length, datum, collation, display) in enumerate(metadata, 1)]
        displays = [(i, display) for i, _, display in raw]
        for extended in (False, True):
            mode = Wire(client, sock, extended)
            mode.query(DEFAULTS, rows=raw, fields=[("adnum", 21), ("adbin", 194), ("pretty", 25)], tag="SELECT 8")
            mode.query(TEXT, rows=displays, fields=[("adnum", 21), ("pretty", 25)], tag="SELECT 8")
            unreal = DEFAULTS.replace("d.adrelid) AS pretty", "4294967295::oid) AS pretty")
            mode.query(unreal, rows=[(i, value, None) for i, value, _ in raw],
                       fields=[("adnum", 21), ("adbin", 194), ("pretty", 25)], tag="SELECT 8")
            mode.query("SELECT pg_catalog.pg_get_expr(d.adbin,0,NULL) AS v FROM pg_catalog.pg_attrdef d "
                       "WHERE d.adrelid=" + OWNER + " AND d.adnum=1",
                       rows=[(None,)], fields=[("v", 25)])

        sql = "SELECT d.adbin FROM pg_catalog.pg_attrdef d WHERE d.adrelid=" + OWNER + " AND d.adnum=2"
        frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                               wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"12TDCZ", frames
        assert client.data_row_values(frames) == [[raw[1][1].encode()]], frames
        assert client.row_description_fields(frames) == [(b"adbin", 2604, 4, 194, -1, -1, 1)], frames
        wire.query("SELECT pg_catalog.pg_get_expr('raw text'::text,0)", state="42883", tag=None)
        wire.query("SELECT pg_catalog.pg_get_expr(NULL,0) AS v", rows=[(None,)], fields=[("v", 25)])
        wire.query("SELECT d.node::text AS v FROM pg_catalog.pg_attrdef AS d(id,rel,num,node) "
                   "WHERE d.rel=" + OWNER + " AND d.num=2", rows=[(raw[1][1],)], fields=[("v", 25)])
        wire.query("SELECT d.adnum FROM pg_catalog.pg_attrdef d WHERE d.adrelid=" + OWNER +
                   " AND pg_catalog.pg_get_expr(d.adbin,0)='7'", rows=[("1",)], fields=[("adnum", 21)])

        wire.command("ALTER TABLE expression_probe.target RENAME TO renamed", "ALTER TABLE")
        for offset in (6, 7):
            displays[offset] = (displays[offset][0], displays[offset][1].replace(".target", ".renamed"))
        wire.query(TEXT, rows=displays, fields=[("adnum", 21), ("pretty", 25)], tag="SELECT 8")
        wire.command("BEGIN", "BEGIN", ready=b"T")
        wire.command("ALTER TABLE expression_probe.defaults ALTER COLUMN n SET DEFAULT 19", "ALTER TABLE", ready=b"T")
        wire.query(TEXT, rows=[("1", "19"), *displays[1:]], fields=[("adnum", 21), ("pretty", 25)], tag="SELECT 8", ready=b"T")
        wire.command("ROLLBACK", "ROLLBACK")
        wire.query(TEXT, rows=displays, fields=[("adnum", 21), ("pretty", 25)], tag="SELECT 8")

        identity_sql = ("SELECT d.adnum FROM pg_catalog.pg_attrdef d WHERE "
                        "d.adrelid='expression_probe.computed'::regclass")
        wire.query(identity_sql, rows=[("1",)], fields=[("adnum", 21)])
        if review.server is not None:
            wire.query(identity_sql.replace("d.adnum", "d.adbin"), state="0A000", tag=None)
            wire.query(identity_sql.replace("d.adnum", "*"), state="0A000", tag=None)
            wire.query(identity_sql.replace("d.adnum", "d.*"), state="0A000", tag=None)
            check_default_recovery(review, wire)
        print("COLUMN_DEFAULT_EXPRESSION_PROTOCOL_COMPLETE")
    finally:
        if review.server is None and owns_schema:
            client.simple_query(sock, "ROLLBACK")
            client.simple_query(sock, "DROP SCHEMA expression_probe CASCADE")
        review.close()


if __name__ == "__main__":
    main()
