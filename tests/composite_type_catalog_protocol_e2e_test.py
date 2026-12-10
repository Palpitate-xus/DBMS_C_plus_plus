#!/usr/bin/env python3
"""Verify standalone composite descriptors, their stable identity and DDL recovery."""
import socket
import sys
import uuid

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    namespace = "composite_wire_" + uuid.uuid4().hex[:12]
    schema_created = False
    reference = "--reference18" in sys.argv
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def execute(sql, tag=None, error=None, ready=b"I"):
        sql = sql.replace("composite_wire", namespace)
        messages = client.simple_query(sock, sql)
        rows, state, _, _, actual_tag, _ = runner.decode_wire_result(messages, include_types=True)
        assert (state, messages[-1]) == (error, (b"Z", ready)), (sql, messages)
        if tag is not None:
            assert actual_tag == tag, (sql, actual_tag, rows)
        return [tuple(row) for row in rows]

    def type_row(label):
        return execute("SELECT oid,typrelid,typarray,typtype FROM pg_catalog.pg_type "
                       f"WHERE typname='{label}' AND typnamespace={schema_oid}::oid")

    def fields(relation):
        return execute("SELECT attname,attnum,atttypid,atttypmod FROM pg_catalog.pg_attribute "
                       f"WHERE attrelid={relation}::oid AND attnum>0 AND NOT attisdropped ORDER BY attnum")

    def check_owner(label, identity):
        oid, relation, array, kind = identity
        assert min(map(int, (oid, relation, array))) > 0 and kind == "c", identity
        assert execute("SELECT relkind,reltype,relfilenode FROM pg_catalog.pg_class "
                       f"WHERE oid={relation}::oid") == [("c", oid, "0")]
        assert execute(f"SELECT typname,typelem FROM pg_catalog.pg_type WHERE oid={array}::oid") == [("_" + label, oid)]

    try:
        execute("CREATE SCHEMA composite_wire", "CREATE SCHEMA")
        schema_created = True
        (schema_oid,), = execute("SELECT oid FROM pg_catalog.pg_namespace WHERE nspname='composite_wire'")
        execute("CREATE TYPE composite_wire.catalog_pair AS (v int, obsolete text)", "CREATE TYPE")
        initial, = type_row("catalog_pair")
        check_owner("catalog_pair", initial)
        assert fields(initial[1]) == [("v", "1", "23", "-1"), ("obsolete", "2", "25", "-1")]

        # A failed descriptor cannot leave the physical type's name occupied.
        execute("CREATE TYPE composite_wire.catalog_bad AS (v missing_composite_field_type)", error="42704")
        assert not type_row("catalog_bad")
        execute("CREATE TYPE composite_wire.catalog_bad AS (v integer)", "CREATE TYPE")
        execute("DROP TYPE composite_wire.catalog_bad", "DROP TYPE")

        execute("BEGIN", "BEGIN", ready=b"T")
        execute("SAVEPOINT before_shape", "SAVEPOINT", ready=b"T")
        execute("ALTER TYPE composite_wire.catalog_pair ADD ATTRIBUTE discarded integer", "ALTER TYPE", ready=b"T")
        execute("ROLLBACK TO SAVEPOINT before_shape", "ROLLBACK", ready=b"T")
        execute("ALTER TYPE composite_wire.catalog_pair DROP ATTRIBUTE obsolete", "ALTER TYPE", ready=b"T")
        execute("ALTER TYPE composite_wire.catalog_pair ADD ATTRIBUTE note varchar(12)", "ALTER TYPE", ready=b"T")
        execute("ALTER TYPE composite_wire.catalog_pair RENAME ATTRIBUTE v TO item", "ALTER TYPE", ready=b"T")
        execute("ALTER TYPE composite_wire.catalog_pair RENAME TO catalog_final", "ALTER TYPE", ready=b"T")
        execute("COMMIT", "COMMIT")
        new_fields = [("item", "1", "23", "-1"), ("note", "3", "1043", "16")]
        assert not type_row("catalog_pair") and type_row("catalog_final") == [initial]
        check_owner("catalog_final", initial)
        assert fields(initial[1]) == new_fields

        execute("CREATE FUNCTION composite_wire.read_catalog(p composite_wire.catalog_final) "
                "RETURNS integer LANGUAGE SQL AS $$SELECT 42$$", "CREATE FUNCTION")
        assert execute("SELECT composite_wire.read_catalog(NULL::composite_wire.catalog_final)") == [("42",)]
        execute("DROP TYPE composite_wire.catalog_final", error="2BP01")
        if server:
            # Schema CASCADE cannot silently strand a function stored elsewhere.
            execute("CREATE SCHEMA composite_wire_external", "CREATE SCHEMA")
            execute("CREATE FUNCTION composite_wire_external.depends(p composite_wire.catalog_final) "
                    "RETURNS integer LANGUAGE SQL AS $$SELECT 42$$", "CREATE FUNCTION")
            execute("DROP SCHEMA composite_wire CASCADE", error="0A000")
            assert type_row("catalog_final") == [initial]
            execute("DROP SCHEMA composite_wire_external CASCADE", "DROP SCHEMA")

        if server:
            prior_pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            assert prior_pid != server["process"].pid
            sock = server["sock"]
            assert not type_row("catalog_pair") and type_row("catalog_final") == [initial]
            check_owner("catalog_final", initial)
            assert fields(initial[1]) == new_fields
            assert execute("SELECT composite_wire.read_catalog(NULL::composite_wire.catalog_final)") == [("42",)]

        execute("DROP TYPE composite_wire.catalog_final CASCADE", "DROP TYPE")
        assert not type_row("catalog_final") and not type_row("_catalog_final")
        assert not execute(f"SELECT relname FROM pg_catalog.pg_class WHERE oid={initial[1]}::oid")
        assert not fields(initial[1])
        execute("CREATE TYPE composite_wire.catalog_final AS (item integer)", "CREATE TYPE")
        recreated, = type_row("catalog_final")
        assert recreated[0] != initial[0]
        execute("SELECT composite_wire.read_catalog(NULL::composite_wire.catalog_final)", error="42883")
        execute("CREATE FUNCTION composite_wire.read_catalog(p composite_wire.catalog_final) "
                "RETURNS integer LANGUAGE SQL AS $$SELECT 43$$", "CREATE FUNCTION")
        execute("BEGIN", "BEGIN", ready=b"T")
        execute("DROP SCHEMA composite_wire CASCADE", "DROP SCHEMA", ready=b"T")
        execute("ROLLBACK", "ROLLBACK")
        assert type_row("catalog_final") == [recreated]
        assert execute("SELECT composite_wire.read_catalog(NULL::composite_wire.catalog_final)") == [("43",)]
        execute("DROP SCHEMA composite_wire CASCADE", "DROP SCHEMA")
        schema_created = False
        assert not type_row("catalog_final") and not type_row("_catalog_final")
        print("Composite catalog identities, field ordinals, and routine dependency verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            if schema_created:
                execute("DROP SCHEMA IF EXISTS composite_wire CASCADE", "DROP SCHEMA")
            sock.close()


if __name__ == "__main__":
    main()
