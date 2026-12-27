#!/usr/bin/env python3
"""Check catalog rows and the collation declared by actual table columns."""

import json
import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


CATALOG = "SELECT c.* FROM pg_catalog.pg_collation c WHERE c.oid IN (100,950,951,962) ORDER BY c.oid"
FIELDS = [
    ("oid", 26, 4), ("collname", 19, 64), ("collnamespace", 26, 4), ("collowner", 26, 4),
    ("collprovider", 18, 1), ("collisdeterministic", 16, 1), ("collencoding", 23, 4),
    ("collcollate", 25, -1), ("collctype", 25, -1), ("colllocale", 25, -1),
    ("collicurules", 25, -1), ("collversion", 25, -1),
]
COLLATIONS = [
    ("100", "default", "11", "10", "d", "t", "-1", None, None, None, None, None),
    ("950", "C", "11", "10", "c", "t", "-1", "C", "C", None, None, None),
    ("951", "POSIX", "11", "10", "c", "t", "-1", "POSIX", "POSIX", None, None, None),
    ("962", "ucs_basic", "11", "10", "b", "t", "6", None, None, "C", None, "1"),
]
DDL = ('CREATE TABLE coll_probe.column_probe(id integer DEFAULT 7, plain text, '
       'bytewise text COLLATE "C" DEFAULT \'pending\', portable text COLLATE "POSIX", '
       'unicode_name text COLLATE ucs_basic)')
DECLARATIONS = [
    ("id", "0", None), ("plain", "100", "default"), ("bytewise", "950", "C"),
    ("portable", "951", "POSIX"), ("unicode_name", "962", "ucs_basic"),
]
COLUMN_QUERY = (
    "SELECT a.attname, a.attcollation, c.collname FROM pg_catalog.pg_attribute a "
    "LEFT JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation "
    "WHERE a.attrelid='coll_probe.column_probe'::regclass AND a.attnum>0 "
    "AND NOT a.attisdropped ORDER BY a.attnum"
)
COLUMN_FIELDS = [("attname", 19), ("attcollation", 26), ("collname", 19)]
DETAIL_QUERY = """
SELECT a.attname,
  pg_catalog.format_type(a.atttypid, a.atttypmod),
  (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true)
   FROM pg_catalog.pg_attrdef d
   WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef),
  a.attnotnull,
  (SELECT c.collname FROM pg_catalog.pg_collation c, pg_catalog.pg_type t
   WHERE c.oid = a.attcollation AND t.oid = a.atttypid AND a.attcollation <> t.typcollation) AS attcollation,
  a.attidentity,
  a.attgenerated
FROM pg_catalog.pg_attribute a
WHERE a.attrelid = '{oid}' AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"""
DETAILS = [
    ("id", "integer", "7", "f", None, "", ""), ("plain", "text", None, "f", None, "", ""),
    ("bytewise", "text", "'pending'::text", "f", "C", "", ""),
    ("portable", "text", None, "f", "POSIX", "", ""),
    ("unicode_name", "text", None, "f", "ucs_basic", "", ""),
]
DETAIL_FIELDS = [("attname", 19), ("format_type", 25), ("pg_get_expr", 25), ("attnotnull", 16),
                 ("attcollation", 19), ("attidentity", 18), ("attgenerated", 18)]


def correlated_catalog_rows(wire, local):
    wire.command("CREATE TABLE coll_probe.oid_probe(id integer, collation_id oid, type_id oid, divisor integer)",
                 "CREATE TABLE")
    wire.command("INSERT INTO coll_probe.oid_probe VALUES "
                 "(1,950,23,1),(2,951,25,1),(3,950,23,1),(4,4294967295,23,1),"
                 "(5,950,4294967295,0),(6,NULL,23,0),(7,950,NULL,0)", "INSERT 0 7")
    statement = """
        SELECT p.id,
          (SELECT t.typname FROM pg_catalog.pg_type t WHERE t.oid=p.type_id)::text AS typ,
          (SELECT c.collname FROM pg_catalog.pg_collation c WHERE p.collation_id=c.oid)::text AS collation_name,
          (SELECT t.typname FROM pg_catalog.pg_type t CROSS JOIN pg_catalog.pg_collation c
           WHERE p.collation_id=c.oid AND p.type_id=t.oid)::text AS both_present
        FROM coll_probe.oid_probe p ORDER BY p.id
    """
    rows = [("1", "int4", "C", "int4"), ("2", "text", "POSIX", "text"), ("3", "int4", "C", "int4"),
            ("4", "int4", None, None), ("5", None, "C", None), ("6", "int4", None, None), ("7", None, "C", None)]
    for extended in (False, True):
        mode = Wire(wire.client, wire.sock, extended)
        mode.query(statement, rows=rows, tag="SELECT 7",
                   fields=[("id", 23), ("typ", 25), ("collation_name", 25), ("both_present", 25)])
        mode.query("SELECT (SELECT c.collname FROM pg_catalog.pg_collation c "
                   "WHERE c.oid=p.collation_id OR c.oid=100)::text AS name "
                   "FROM coll_probe.oid_probe p WHERE p.id=4",
                   rows=[("default",)], fields=[("name", 25)])

    if local:
        # Preserve this evaluator's short circuit order, including NULL AND x.
        for key, predicate in (
                (5, "1/p.divisor=1 AND t.oid=p.type_id"),
                (6, "c.oid=p.collation_id AND t.oid=p.type_id AND 1/p.divisor=1"),
                (7, "c.oid=p.collation_id AND t.oid=p.type_id AND 1/p.divisor=1")):
            wire.query("SELECT (SELECT t.typname FROM pg_catalog.pg_type t, pg_catalog.pg_collation c "
                       f"WHERE {predicate}) FROM coll_probe.oid_probe p WHERE p.id={key}",
                       tag=None, state="22012")


def check_ordering(review, wire):
    # The catalog name is not the libc locale name. SQL must retain that
    # distinction through projection, temporary sort files and recovery.
    wire.command("CREATE COLLATION coll_probe.us_order (provider=libc, locale='en_US.UTF-8')",
                 "CREATE COLLATION")
    wire.command("CREATE TABLE coll_probe.words(id int PRIMARY KEY, label text COLLATE coll_probe.us_order, "
                 "short varchar(8) COLLATE coll_probe.us_order, fixed char(8) COLLATE coll_probe.us_order)",
                 "CREATE TABLE")
    words = ["Z", "a", "B", "á", "b", "Ä", "A", "z", None, "A "]
    for start in range(0, 1200, 100):
        batch = []
        for i in range(start, start + 100):
            text = words[i % len(words)]
            literal = "NULL" if text is None else f"'{text}'"
            batch.append(f"({i},{literal},{literal},{literal})")
        wire.command("INSERT INTO coll_probe.words VALUES " + ",".join(batch), "INSERT 0 100")

    # PostgreSQL 18.6 with the libc en_US.UTF-8 locale, NULLS LAST.
    natural = ["a", "A", "A ", "á", "Ä", "b", "B", "z", "Z", None]
    binary = sorted(x for x in words if x is not None) + [None]
    source = " FROM coll_probe.words WHERE id < 1200"
    ordered = "SELECT id, label AS val" + source + " ORDER BY val, id DESC"
    for memory, method in (("4MB", "memory"), ("64kB", "external merge")):
        wire.command(f"SET work_mem='{memory}'", "SET")
        for extended in (False, True):
            w = Wire(wire.client, wire.sock, extended)
            for key, order in (("label", natural), ("short", natural), ("fixed", natural),
                               ('label COLLATE "C"', binary), ('label COLLATE "POSIX"', binary),
                               ("label COLLATE coll_probe.us_order", natural)):
                ranks = {value: i for i, value in enumerate(order)}
                if key == "fixed":
                    ranks["A "] = ranks["A"]
                ids = sorted(range(1200), key=lambda i: (ranks[words[i % len(words)]], -i))
                w.query("SELECT id" + source + f" ORDER BY {key}, id DESC",
                        rows=[(str(i),) for i in ids], tag="SELECT 1200", fields=[("id", 23)])
                if key == "label":
                    w.query(ordered, rows=[(str(i), words[i % len(words)]) for i in ids],
                            fields=[("id", 23), ("val", 25)], tag="SELECT 1200")
            w.query("SELECT label" + source + " ORDER BY label OFFSET 10 FETCH NEXT 5 ROWS WITH TIES",
                    rows=[("a",)] * 110, tag="SELECT 110", fields=[("label", 25)])
        if review.server:
            rows, state, msg, _, tag = review.runner.decode_wire_result(wire.send_statements(
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + ordered))
            assert state is None and tag == "EXPLAIN", (state, msg)
            nodes = [json.loads(rows[0][0])["plan"]]
            for node in nodes:
                nodes.extend(node["children"])
            sort, = [node for node in nodes if node["nodeType"] == "TypedSort"]
            assert sort["sortMethod"] == method, sort

    if review.server:
        review.runner.restart_ours_after_crash(review.server, review.client)
        wire = Wire(review.client, review.server["sock"])
    wire.command("SET work_mem='64kB'", "SET")
    wire.query("SELECT label" + source + " ORDER BY label DESC NULLS FIRST",
               rows=[(value,) for value in reversed(natural) for _ in range(120)], tag="SELECT 1200")
    wire.command("RESET work_mem", "RESET")


def main():
    review = Review("PG_COLLATION_CATALOG")
    client, sock = review.client, review.sock
    wire = Wire(client, sock)
    owns_schema = False

    def columns(expected, ready=b"I"):
        for extended in (False, True):
            Wire(client, sock, extended).query(COLUMN_QUERY, rows=expected, fields=COLUMN_FIELDS,
                                               tag=f"SELECT {len(expected)}", ready=ready)

    try:
        for extended in (False, True):
            mode = Wire(client, sock, extended)
            frames = mode.send_statements(CATALOG)
            mode.check(CATALOG, frames, rows=COLLATIONS, fields=[(n, oid) for n, oid, _ in FIELDS], tag="SELECT 4")
            assert client.row_description_fields(frames) == [
                (name.encode(), 3456, number, oid, size, -1, 0)
                for number, (name, oid, size) in enumerate(FIELDS, 1)], frames

        sql = ("SELECT oid,collname,collprovider,collisdeterministic,collencoding,collcollate,colllocale "
               "FROM pg_catalog.pg_collation WHERE oid=$1")
        frames = wire.exchange(wire.parse(sql, oids=(26,)) +
                               wire.bind(arguments=(b"950",), result_format=1) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"12TDCZ", frames
        assert client.data_row_values(frames) == [[struct.pack("!I", 950), b"C", b"c", b"\x01",
                                                   struct.pack("!i", -1), b"C", None]], frames
        assert [field[-1] for field in client.row_description_fields(frames)] == [1] * 7, frames

        wire.command("CREATE SCHEMA coll_probe", "CREATE SCHEMA")
        owns_schema = True
        wire.command(DDL, "CREATE TABLE")
        columns(DECLARATIONS)
        identity = wire.send_statements("SELECT 'coll_probe.column_probe'::regclass::oid AS id")
        oid = int(client.data_row_values(identity)[0][0])
        for extended in (False, True):
            Wire(client, sock, extended).query(DETAIL_QUERY.format(oid=oid), rows=DETAILS,
                                               fields=DETAIL_FIELDS, tag="SELECT 5")
        correlated_catalog_rows(wire, review.server is not None)
        wire.query("SELECT a.attname FROM pg_catalog.pg_attribute a "
                   f"WHERE ('{oid}'=a.attrelid OR a.attrelid=3456) AND a.attnum>0 ORDER BY a.attrelid,a.attnum",
                   rows=[(column[0],) for column in FIELDS + DECLARATIONS], fields=[("attname", 19)], tag="SELECT 17")
        wire.command("INSERT INTO coll_probe.column_probe(bytewise) VALUES ('b'),('a'),('A')", "INSERT 0 3")
        wire.query("SELECT bytewise FROM coll_probe.column_probe ORDER BY bytewise",
                   rows=[("A",), ("a",), ("b",)], fields=[("bytewise", 25)], tag="SELECT 3")
        wire.command("BEGIN", "BEGIN", ready=b"T")
        wire.command('ALTER TABLE coll_probe.column_probe ADD COLUMN added text COLLATE "C"',
                     "ALTER TABLE", ready=b"T")
        columns([*DECLARATIONS, ("added", "950", "C")], b"T")
        wire.command("ROLLBACK", "ROLLBACK")
        columns(DECLARATIONS)

        wire.command("CREATE TABLE coll_probe.pg_collation(oid oid, marker integer)", "CREATE TABLE")
        wire.command("INSERT INTO coll_probe.pg_collation VALUES (950,17)", "INSERT 0 1")
        wire.command("SET search_path=coll_probe,pg_catalog,public", "SET")
        wire.query("SELECT marker FROM pg_collation", rows=[("17",)], fields=[("marker", 23)])
        wire.query("SELECT (SELECT c.marker FROM pg_collation c WHERE c.oid=p.collation_id)::integer AS marker "
                   "FROM coll_probe.oid_probe p WHERE p.id IN (1,2) ORDER BY p.id",
                   rows=[("17",), (None,)], fields=[("marker", 23)], tag="SELECT 2")
        wire.query("SELECT collname FROM pg_catalog.pg_collation WHERE oid=950",
                   rows=[("C",)], fields=[("collname", 19)])

        if review.server is not None:
            wire.query("SELECT oid,collname,collisdeterministic FROM pg_catalog.pg_collation "
                       "WHERE oid>=9000 ORDER BY oid", rows=[("9002", "nocase", "f"), ("9003", "reverse", "t"),
                                                           ("9004", "C.utf8", "t")],
                       fields=[("oid", 26), ("collname", 19), ("collisdeterministic", 16)], tag="SELECT 3")
            wire.command("ALTER TABLE coll_probe.column_probe ADD COLUMN local text COLLATE nocase", "ALTER TABLE")
            columns([*DECLARATIONS, ("local", "9002", "nocase")])
        check_ordering(review, wire)
        print("PG_COLLATION_CATALOG_COMPLETE")
    finally:
        if review.server is None and owns_schema:
            client.simple_query(sock, "ROLLBACK")
            client.simple_query(sock, "DROP SCHEMA coll_probe CASCADE")
        review.close()


if __name__ == "__main__":
    main()
