#!/usr/bin/env python3
"""Compare multi-action ALTER TYPE with PostgreSQL 18.6 and recover its catalog."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    server = None
    if "--reference18" in sys.argv:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def sql(statement, tag=None, rows=None, types=None, error=None, tx=b"I"):
        packets = client.simple_query(sock, statement)
        values, state, message, _, actual, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, actual, packets[-1]) == (error, tag, (b"Z", tx)), (statement, state, message, packets)
        if rows is not None:
            assert values == rows, (statement, values, rows)
        if types is not None:
            assert oids == types, (statement, oids, types)
        return values

    name = "composite_attribute_batch_v44"
    table = name + "_rows"
    alter = f"ALTER TYPE {name} "
    created = False
    table_created = False

    def identity():
        return sql("SELECT oid,typrelid,typarray FROM pg_catalog.pg_type "
                   f"WHERE oid='{name}'::regtype::oid", "SELECT 1")[0]

    def fields(expected, dropped, tx=b"I"):
        assert sql("SELECT attnum,attname,atttypid,atttypmod FROM pg_catalog.pg_attribute "
                   f"WHERE attrelid={record[1]}::oid AND attnum>0 AND NOT attisdropped ORDER BY attnum",
                   f"SELECT {len(expected)}", tx=tx) == [list(map(str, field)) for field in expected]
        sql("SELECT attnum,atttypid FROM pg_catalog.pg_attribute "
            f"WHERE attrelid={record[1]}::oid AND attnum>0 AND attisdropped ORDER BY attnum",
            f"SELECT {len(dropped)}", [[str(n), '0'] for n in dropped], tx=tx)

    def check_record():
        oid = int(record[0])
        statement = f"SELECT '(9,2,\"\")'::{name} AS result"
        sql(statement, "SELECT 1", [['(9,2,"")']], [oid])
        send = client.typed
        sock.sendall(send(b"P", b"\0" + statement.encode() + b"\0\0\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) + send(b"D", b"P\0") +
                     send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [k for k, _ in packets] == [b"1", b"2", b"T", b"D", b"C", b"Z"], packets
        assert client.row_description_fields([packets[2]]) == [(b"result", 0, 0, oid, -1, -1, 1)]
        record_bytes = struct.pack("!iiiqiiiii", 3, 20, 8, 9, 23, 4, 2, 25, 0)
        assert packets[3:] == [(b"D", struct.pack("!Hi", 1, len(record_bytes)) + record_bytes),
                               (b"C", b"SELECT 1\0"), (b"Z", b"I")], packets

    try:
        sql(f'CREATE TYPE {name} AS (a int,x bigint,"p to" text)', "CREATE TYPE")
        created = True
        record = identity()
        sql(alter + 'ADD ATTRIBUTE "amount, tax" numeric(8,2), /* separator, not an edit */ '
            'ALTER ATTRIBUTE "p to" SET DATA TYPE varchar(12), DROP ATTRIBUTE a', "ALTER TYPE")
        fields([(2, 'x', 20, -1), (3, 'p to', 1043, 16), (4, 'amount, tax', 1700, 524294)], [1])
        sql(f"SELECT '(5,label,12.345)'::{name}", "SELECT 1", [['(5,label,12.35)']], [int(record[0])])

        # Same spelling and data type still designate a new field after DROP.
        sql(alter + 'ADD ATTRIBUTE "p to" varchar(12), DROP ATTRIBUTE "p to" RESTRICT', "ALTER TYPE")
        stable = [(2, 'x', 20, -1), (4, 'amount, tax', 1700, 524294), (5, 'p to', 1043, 16)]
        fields(stable, [1, 3])

        sql(f"CREATE TABLE {table} (k int PRIMARY KEY, v {name})", "CREATE TABLE")
        table_created = True
        sql(f"INSERT INTO {table} VALUES (1,'(5,12.35,keep)')", "INSERT 0 1")
        sql(alter + 'ADD ATTRIBUTE n text, ALTER ATTRIBUTE x TYPE integer', error="0A000")
        fields(stable, [1, 3])
        sql(f"SELECT k,v FROM {table}", "SELECT 1", [['1','(5,12.35,keep)']], [23,int(record[0])])
        sql(f"DROP TABLE {table}", "DROP TABLE")
        table_created = False
        for actions, state in (
            ("ADD ATTRIBUTE n int, DROP ATTRIBUTE n", "42703"),
            ("ADD ATTRIBUTE n int, ALTER ATTRIBUTE n TYPE text", "42703"),
            ("ADD ATTRIBUTE n int, ADD ATTRIBUTE n text", "42701"),
            ('ADD ATTRIBUTE n int, ALTER ATTRIBUTE x TYPE int, ALTER ATTRIBUTE x TYPE smallint', "0A000"),
            ('ALTER ATTRIBUTE x TYPE int, DROP ATTRIBUTE x', "42703"),
            ('DROP ATTRIBUTE x, ADD ATTRIBUTE n composite_missing_type_v44', "42704"),
            ('ADD ATTRIBUTE n int,', "42601"),
            ('RENAME ATTRIBUTE x TO y, ADD ATTRIBUTE n int', "42601"),
            ('ADD ATTRIBUTE n int, RENAME ATTRIBUTE x TO y', "42601"),
        ):
            sql(alter + actions, error=state)
            fields(stable, [1, 3])
            assert identity() == record

        sql("BEGIN", "BEGIN", tx=b"T")
        sql("SAVEPOINT before_edits", "SAVEPOINT", tx=b"T")
        sql(alter + 'DROP ATTRIBUTE x, DROP ATTRIBUTE IF EXISTS not_a_field, ADD ATTRIBUTE trial text',
            "ALTER TYPE", tx=b"T")
        fields(stable[1:] + [(6, 'trial', 25, -1)], [1, 2, 3], tx=b"T")
        sql(alter + 'ADD ATTRIBUTE y text, ADD ATTRIBUTE trial integer', error="42701", tx=b"E")
        sql("ROLLBACK TO before_edits", "ROLLBACK", tx=b"T")
        fields(stable, [1, 3], tx=b"T")
        sql(alter + 'DROP ATTRIBUTE "amount, tax", ALTER ATTRIBUTE "p to" TYPE int, ADD ATTRIBUTE note text',
            "ALTER TYPE", tx=b"T")
        sql(alter + 'RENAME ATTRIBUTE "p to" TO "to"', "ALTER TYPE", tx=b"T")
        sql("COMMIT", "COMMIT")
        final = [(2, 'x', 20, -1), (5, 'to', 23, -1), (6, 'note', 25, -1)]
        fields(final, [1, 3, 4])
        check_record()
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
        assert identity() == record
        fields(final, [1, 3, 4])
        check_record()
        if server:
            sql("BEGIN", "BEGIN", tx=b"T")
            sql(alter + 'ADD ATTRIBUTE abandoned text, DROP ATTRIBUTE note', "ALTER TYPE", tx=b"T")
            fields(final[:2] + [(7, 'abandoned', 25, -1)], [1, 3, 4, 6], tx=b"T")
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert identity() == record
            fields(final, [1, 3, 4])
            check_record()
        print("Composite attribute batches preserve slots, reject partial edits and recover the binary layout.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            try:
                client.simple_query(sock, "ROLLBACK")
                if table_created:
                    sql(f"DROP TABLE {table}", "DROP TABLE")
                if created:
                    sql(f"DROP TYPE {name}", "DROP TYPE")
            finally:
                sock.close()


if __name__ == "__main__":
    main()
