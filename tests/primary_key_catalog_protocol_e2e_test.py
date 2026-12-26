#!/usr/bin/env python3
"""Verify primary and unique constraint identities over the PostgreSQL wire."""

import json
import struct

from compat.numeric_type_review import Review
from pg_foreign_key_catalog_protocol_e2e_test import assert_definition, catalog_oid, relation_oid, value
from primary_index_catalog_protocol_e2e_test import INDEX, TABLE, setup
from session_setting_functions_protocol_e2e_test import Wire


PRIMARY_FIELDS = [("conname", 19), ("contype", 18), ("conrelid", 26), ("conindid", 26), ("conkey", 1005),
                  ("confrelid", 26), ("confkey", 1005), ("confupdtype", 18), ("confdeltype", 18)]
PRIMARY_SQL = ("SELECT " + ", ".join(name for name, _ in PRIMARY_FIELDS) +
               " FROM pg_catalog.pg_constraint WHERE oid='{key}'")
PSQL_INDEX_LIST = (
    "SELECT c2.relname, i.indisprimary, i.indisunique, i.indisclustered, i.indisvalid, "
    "pg_catalog.pg_get_indexdef(i.indexrelid, 0, true), "
    "pg_catalog.pg_get_constraintdef(con.oid, true), contype, condeferrable, condeferred, "
    "i.indisreplident, c2.reltablespace, con.conperiod "
    "FROM pg_catalog.pg_class c, pg_catalog.pg_class c2, pg_catalog.pg_index i "
    "LEFT JOIN pg_catalog.pg_constraint con ON (conrelid=i.indrelid AND conindid=i.indexrelid "
    "AND contype IN ('p','u','x')) "
    "WHERE c.oid='{owner}' AND c.oid=i.indrelid AND i.indexrelid=c2.oid "
    "ORDER BY i.indisprimary DESC, c2.relname")
PSQL_FIELDS = [("relname", 19), ("indisprimary", 16), ("indisunique", 16), ("indisclustered", 16),
               ("indisvalid", 16), ("pg_get_indexdef", 25), ("pg_get_constraintdef", 25), ("contype", 18),
               ("condeferrable", 16), ("condeferred", 16), ("indisreplident", 16), ("reltablespace", 26), ("conperiod", 16)]


def check_primary(wire, constraint, owner, index, name, keys, ready=b"I"):
    sql = PRIMARY_SQL.format(key=constraint)
    frames = wire.send_statements(sql)
    wire.check(sql, frames, rows=[(name, "p", owner, index, keys, "0", None, " ", " ")],
               fields=PRIMARY_FIELDS, ready=ready)
    assert wire.client.row_description_fields(frames)[3] == (b"conindid", 2606, 11, 26, 4, -1, 0), frames


def binary_key(wire, constraint, index):
    sql = "SELECT conindid,conkey,confkey FROM pg_catalog.pg_constraint WHERE oid=$1"
    frames = wire.exchange(wire.parse(sql, oids=(26,)) + wire.bind(arguments=(constraint.encode(),), result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert b"".join(kind for kind, _ in frames) == b"12TDCZ", frames
    assert wire.client.row_description_fields(frames) == [
        (b"conindid", 2606, 11, 26, 4, -1, 1), (b"conkey", 2606, 21, 1005, -1, -1, 1),
        (b"confkey", 2606, 22, 1005, -1, -1, 1)], frames
    key = struct.pack("!IIIII", 1, 0, 21, 2, 1) + struct.pack("!IhIh", 2, 2, 2, 1)
    backing = struct.pack("!I", int(index)) if index else None
    assert wire.client.data_row_values(frames) == [[backing, key, None]], frames


def unique_constraints(review):
    wire = Wire(review.client, review.sock)
    wire.command("CREATE SCHEMA uq_catalog", "CREATE SCHEMA")
    wire.command('CREATE TABLE uq_catalog.items(a int, b int, c int UNIQUE, d int CONSTRAINT label UNIQUE, '
                 'CONSTRAINT "pair,key" UNIQUE (b,a) DEFERRABLE INITIALLY DEFERRED)', "CREATE TABLE")
    wire.command("ALTER TABLE uq_catalog.items ADD UNIQUE (d,a)", "ALTER TABLE")
    owner = relation_oid(wire, "uq_catalog.items")
    names = ["items_c_key", "items_d_a_key", "label", "pair,key"]
    ids = [catalog_oid(wire, owner, name) for name in names]
    assert len(set(ids + [owner])) == 5
    sql = ("SELECT conname,contype,condeferrable,condeferred,conenforced,convalidated,conkey,confkey,"
           "connoinherit FROM pg_catalog.pg_constraint "
           f"WHERE conrelid='{owner}' AND confrelid=0 AND contype='u' ORDER BY conname")
    fields = [("conname", 19), ("contype", 18), ("condeferrable", 16), ("condeferred", 16),
              ("conenforced", 16), ("convalidated", 16), ("conkey", 1005), ("confkey", 1005), ("connoinherit", 16)]
    expected = [(name, "u", flag, flag, "t", "t", key, None, "t")
                for name, flag, key in zip(names, "ffft", ["{3}", "{4,1}", "{4}", "{2,1}"])]
    for mode in (wire, Wire(wire.client, wire.sock, extended=True)):
        mode.query(sql, rows=expected, fields=fields, tag="SELECT 4")
        for oid, definition in zip(ids, ["UNIQUE (c)", "UNIQUE (d, a)", "UNIQUE (d)",
                                         "UNIQUE (b, a) DEFERRABLE INITIALLY DEFERRED"]):
            assert_definition(mode, oid, definition)
    # The local catalog does not yet expose an implicit UNIQUE index OID.
    backing = None if review.server else value(wire, f"SELECT conindid FROM pg_constraint WHERE oid='{ids[-1]}'")
    binary_key(wire, ids[-1], backing)
    wire.command('ALTER TABLE uq_catalog.items RENAME CONSTRAINT "pair,key" TO pair_new', "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.items RENAME COLUMN c TO code", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.items RENAME COLUMN b TO region", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.items RENAME TO moved", "ALTER TABLE")
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("ALTER TABLE uq_catalog.moved DROP CONSTRAINT pair_new", "ALTER TABLE", b"T")
    wire.query(PRIMARY_SQL.format(key=ids[-1]), fields=PRIMARY_FIELDS, tag="SELECT 0", ready=b"T")
    if review.server:
        review.runner.restart_ours_after_crash(review.server, review.client)
        wire = Wire(review.client, review.server["sock"])
    else:
        wire.command("ROLLBACK", "ROLLBACK")
    assert [catalog_oid(wire, owner, name) for name in names[:-1] + ["pair_new"]] == ids
    assert_definition(wire, ids[0], "UNIQUE (code)")
    assert_definition(wire, ids[-1], "UNIQUE (region, a) DEFERRABLE INITIALLY DEFERRED")
    wire.command("ALTER TABLE uq_catalog.moved DROP CONSTRAINT pair_new", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.moved ADD CONSTRAINT pair_new UNIQUE (region,a)", "ALTER TABLE")
    replacement = catalog_oid(wire, owner, "pair_new")
    assert replacement not in ids
    assert_definition(wire, replacement, "UNIQUE (region, a)")
    wire.query(PRIMARY_SQL.format(key=ids[-1]), fields=PRIMARY_FIELDS, tag="SELECT 0")
    wire.command("DROP TABLE uq_catalog.moved", "DROP TABLE")
    wire.query(sql, fields=fields, tag="SELECT 0")

    # Removing an unrelated column shifts physical positions, not attnums.
    wire.command("CREATE TABLE uq_catalog.shift(x int, y int UNIQUE, z int, UNIQUE(z,y))", "CREATE TABLE")
    wire.command("ALTER TABLE uq_catalog.shift DROP COLUMN x", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.shift RENAME COLUMN y TO renamed", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.shift ADD UNIQUE(z)", "ALTER TABLE")
    wire.command("ALTER TABLE uq_catalog.shift ADD COLUMN extra int UNIQUE", "ALTER TABLE")
    wire.command("CREATE UNIQUE INDEX independent ON uq_catalog.shift(z,extra)", "CREATE INDEX")
    wire.query("SELECT conname,conkey,pg_get_constraintdef(oid) FROM pg_constraint "
               "WHERE conrelid='uq_catalog.shift'::regclass::oid AND contype='u' ORDER BY conname",
               rows=[("shift_extra_key", "{4}", "UNIQUE (extra)"), ("shift_y_key", "{2}", "UNIQUE (renamed)"),
                     ("shift_z_key", "{3}", "UNIQUE (z)"), ("shift_z_y_key", "{3,2}", "UNIQUE (z, renamed)")],
               tag="SELECT 4")
    wire.command("DROP TABLE uq_catalog.shift", "DROP TABLE")
    wire.command("DROP SCHEMA uq_catalog", "DROP SCHEMA")


def sorted_constraints(review, wire):
    # Include uppercase, prefixes and multibyte identifiers. A short name
    # may sort before its extension regardless of the database locale.
    keys = ["a", "aa", "Z", "z", "A", "门店", "ä", "β"] + [f"field_{i}" for i in range(64)]
    statement = "CREATE TABLE key_order(" + ",".join(
        f'v{i} int CONSTRAINT "{key}" UNIQUE' for i, key in enumerate(keys)) + ")"
    wire.command(statement, "CREATE TABLE")
    owner = relation_oid(wire, "key_order")
    ordered = sorted(enumerate(keys, 1), key=lambda pair: pair[1].encode())
    fields = [("conname", 19), ("conkey", 1005), ("condeferrable", 16)]
    expected = [(key, "{" + str(i) + "}", "f") for i, key in ordered]
    source = ("SELECT conname,conkey,condeferrable FROM pg_constraint "
              "WHERE conrelid='key_order'::regclass::oid AND contype='u'")
    for budget, method in (("64kB", "external merge"), ("16MB", "memory")):
        wire.command(f"SET work_mem='{budget}'", "SET")
        sql = source + " ORDER BY conname"
        for mode in (wire, Wire(wire.client, wire.sock, extended=True)):
            mode.query(sql, fields=fields, rows=expected, tag=f"SELECT {len(keys)}")
            mode.query(source + ' ORDER BY conname COLLATE "C" DESC LIMIT 5 OFFSET 3', fields=fields,
                       rows=expected[::-1][3:8], tag="SELECT 5")
        binary = sql.replace("'key_order'::regclass::oid", "$1")
        frames = wire.exchange(wire.parse(binary, oids=(26,)) + wire.bind(arguments=(owner.encode(),), result_format=1)
                               + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"12T" + b"D" * len(keys) + b"CZ", frames
        assert wire.client.data_row_values(frames) == [
            [key.encode(), struct.pack("!IIIIIIh", 1, 0, 21, 1, 1, 2, i), bytes(1)] for i, key in ordered]
        if review.server:
            frames = wire.send_statements("EXPLAIN (FORMAT JSON, ANALYZE TRUE, TIMING FALSE) " + sql)
            plan = json.loads("\n".join(row[0].decode() for row in wire.client.data_row_values(frames)))
            def sorts(node):
                if "sortMethod" in node:
                    yield node["sortMethod"]
                for subplan in node.get("children", []):
                    yield from sorts(subplan)
            assert list(sorts(plan["plan"])) == [method], plan
    wire.command("RESET work_mem", "RESET")
    wire.command("DROP TABLE key_order", "DROP TABLE")


def main():
    review = Review("PRIMARY_KEY_CATALOG")
    wire = Wire(review.client, review.sock)
    extended = Wire(wire.client, wire.sock, extended=True)
    try:
        setup(wire)
        owner, index = relation_oid(wire, TABLE), relation_oid(wire, INDEX)
        constraint = catalog_oid(wire, owner, "accounts_key")
        assert len({owner, index, constraint}) == 3
        for mode in (wire, extended):
            check_primary(mode, constraint, owner, index, "accounts_key", "{2,1}")
            assert_definition(mode, constraint, "PRIMARY KEY (b, a)")
            mode.query(PSQL_INDEX_LIST.format(owner=owner), fields=PSQL_FIELDS,
                       rows=[("accounts_key", "t", "t", "f", "t",
                              f"CREATE UNIQUE INDEX accounts_key ON {TABLE} USING btree (b, a)",
                              "PRIMARY KEY (b, a)", "p", "f", "f", "f", "0", "f")])
        binary_key(wire, constraint, index)

        wire.command("CREATE TABLE pk_catalog.child(a integer, b integer, "
                     f"CONSTRAINT child_key FOREIGN KEY (a,b) REFERENCES {TABLE}(a,b))", "CREATE TABLE")
        child = relation_oid(wire, "pk_catalog.child")
        fk = catalog_oid(wire, child, "child_key")
        for mode in (wire, extended):
            mode.query("SELECT conname,conindid,confkey FROM pg_catalog.pg_constraint "
                       f"WHERE confrelid='{owner}' AND conrelid='{child}'", rows=[("child_key", index, "{1,2}")],
                       fields=[("conname", 19), ("conindid", 26), ("confkey", 1005)])
        assert_definition(wire, fk, "FOREIGN KEY (a, b) REFERENCES pk_catalog.accounts(a, b)")
        wire.command("DROP TABLE pk_catalog.child", "DROP TABLE")

        wire.command(f"ALTER TABLE {TABLE} RENAME COLUMN b TO changed", "ALTER TABLE")
        wire.command(f"ALTER TABLE {TABLE} RENAME CONSTRAINT accounts_key TO renamed_key", "ALTER TABLE")
        wire.command(f"ALTER TABLE {TABLE} RENAME TO moved", "ALTER TABLE")
        wire.command("CREATE SCHEMA pk_other", "CREATE SCHEMA")
        wire.command("ALTER TABLE pk_catalog.moved SET SCHEMA pk_other", "ALTER TABLE")
        assert catalog_oid(wire, owner, "renamed_key") == constraint
        check_primary(extended, constraint, owner, index, "renamed_key", "{2,1}")
        assert_definition(wire, constraint, "PRIMARY KEY (changed, a)")
        moved = "pk_other.moved"

        wire.command("BEGIN", "BEGIN", b"T")
        wire.command(f"ALTER TABLE {moved} DROP CONSTRAINT renamed_key", "ALTER TABLE", b"T")
        wire.query(PRIMARY_SQL.format(key=constraint), fields=PRIMARY_FIELDS, tag="SELECT 0", ready=b"T")
        wire.command("ROLLBACK", "ROLLBACK")
        check_primary(wire, constraint, owner, index, "renamed_key", "{2,1}")

        wire.command(f"ALTER TABLE {moved} ALTER COLUMN changed TYPE bigint", "ALTER TABLE")
        rebuilt_index = relation_oid(wire, "pk_other.renamed_key")
        rebuilt = catalog_oid(wire, owner, "renamed_key")
        assert len({owner, index, constraint, rebuilt_index, rebuilt}) == 5
        wire.query(PRIMARY_SQL.format(key=constraint), fields=PRIMARY_FIELDS, tag="SELECT 0")
        check_primary(wire, rebuilt, owner, rebuilt_index, "renamed_key", "{2,1}")

        wire.command(f"DROP TABLE {moved}", "DROP TABLE")
        wire.query(PRIMARY_SQL.format(key=rebuilt), fields=PRIMARY_FIELDS, tag="SELECT 0")
        sorted_constraints(review, wire)
        unique_constraints(review)
        print("PRIMARY_KEY_CATALOG_COMPLETE", flush=True)
    finally:
        review.close()


if __name__ == "__main__":
    main()
