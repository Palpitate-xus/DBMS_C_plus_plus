#!/usr/bin/env python3
"""Compare target-only composite field assignments with PostgreSQL 18.6."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4, record_text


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

    def simple(sql, tag=None, expected=None, error=None, tx=b"I"):
        packets = client.simple_query(sock, sql)
        rows, code, _, names, actual_tag, oids = runner.decode_wire_result(packets, include_types=True)
        assert code == error and packets[-1] == (b"Z", tx), (sql, packets)
        assert actual_tag == tag, (sql, packets)
        if expected is not None:
            assert rows == expected, (sql, rows, expected)
        return rows, names, oids

    def binary_note(oid, leaf_oid):
        sql = "UPDATE field_writes_v41 SET p.t='done' WHERE k=2 RETURNING p"
        send = client.typed
        sock.sendall(send(b"P", b"\0" + sql.encode() + b"\0\0\0") + send(b"D", b"S\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) + send(b"D", b"P\0") +
                     send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [part for part, _ in packets] == [b"1", b"t", b"T", b"2", b"T", b"D", b"C", b"Z"], packets
        for i, fmt in ((2, 0), (4, 1)):
            desc = client.row_description_fields([packets[i]])
            assert [(name, typ, size, mod, codec) for name, _, _, typ, size, mod, codec in desc] == [(b"p", oid, -1, -1, fmt)], desc
        got = packets[5][1]
        wanted = binary_record((23, None), (1043, b"done"), (leaf_oid, binary_record((23, int4(7)), (25, None))))
        assert got == struct.pack("!H", 1) + binary_field(wanted), (got.hex(), wanted.hex())
        assert packets[-2:] == [(b"C", b"UPDATE 1\0"), (b"Z", b"I")], packets

    def update(assignments, key, text):
        result = simple(f"UPDATE field_writes_v41 SET {assignments} WHERE k={key} RETURNING k,p",
                        "UPDATE 1", [[str(key), text]])
        assert result[1:] == (["k", "p"], [23, pair_oid]), result

    def shape(n, t, a, label):
        return record_text(None if n is None else str(n), t,
                           record_text(None if a is None else str(a), label))

    table_made = leaf_made = pair_made = seq_made = False
    try:
        simple('CREATE TYPE field_leaf_v41 AS (a integer,"price.usd" text)', "CREATE TYPE")
        leaf_made = True
        simple("CREATE TYPE field_pair_v41 AS (n integer,removed integer,t varchar(4),d field_leaf_v41)", "CREATE TYPE")
        pair_made = True
        simple("ALTER TYPE field_pair_v41 DROP ATTRIBUTE removed", "ALTER TYPE")
        simple('CREATE TABLE field_writes_v41(k integer PRIMARY KEY,p field_pair_v41,"a.b" int DEFAULT 44)', "CREATE TABLE")
        table_made = True
        simple("CREATE SEQUENCE field_seq_v41", "CREATE SEQUENCE")
        seq_made = True
        identity = "SELECT 'field_writes_v41'::regclass::oid,'field_pair_v41'::regtype::oid,'field_leaf_v41'::regtype::oid"
        table_oid, pair_oid, leaf_oid = map(int, simple(identity, "SELECT 1")[0][0])
        assert min(table_oid, pair_oid, leaf_oid) > 0
        simple("INSERT INTO field_writes_v41 VALUES (1,ROW(9,'orig',ROW(6,'nest')::field_leaf_v41)::field_pair_v41,4),(2,NULL,8)", "INSERT 0 2")

        update("p.n=(p).n+1", 1, shape(10, 'orig', 6, 'nest'))
        update("p.t='',p.d.a=7", 2, shape(None, '', 7, None))
        update("p.n=(p).d.a,p.d.a=(p).n", 1, shape(6, 'orig', 10, 'nest'))
        update("p.t=nextval('field_seq_v41'),p.n=nextval('field_seq_v41')", 1, shape(2, '1', 10, 'nest'))
        update("p.d=ROW(5,'old')::field_leaf_v41,p.d.a=7", 1, shape(2, '1', 7, 'old'))
        update("p.d.a=7,p.d=ROW(5,'old')::field_leaf_v41", 1, shape(2, '1', 5, 'old'))
        update("p.n=1,p.n=2", 1, shape(2, '1', 5, 'old'))
        quoted = '  café,"x"\\  '
        update('p.d."price.usd"=\'  café,"x"\' || chr(92) || \'  \'', 1, shape(2, '1', 5, quoted))

        for assignment, state in [
                ("p.n=1,p=ROW(3,'xy',NULL)::field_pair_v41", "42601"),
                ("p.t=DEFAULT", "0A000"), ("p.n='bad'", "22P02"),
                ("p.t='longer'", "22001"), ("p.n='1'::text", "42804"),
                ("p.n='bad',p.n=2", "22P02"), ("p.removed=0", "42703"),
                ("p.d.bad=8", "42703"), ('"a.b".bad=8', "42804")]:
            simple("UPDATE field_writes_v41 SET " + assignment + " WHERE false RETURNING p", error=state)
        simple("UPDATE field_writes_v41 SET p.n=nextval('field_seq_v41') WHERE false RETURNING p", "UPDATE 0", [])
        simple("SELECT currval('field_seq_v41')", "SELECT 1", [['2']])
        simple('UPDATE field_writes_v41 AS w SET p.n=(w.p).n+1,"a.b"=(w.p).n WHERE k=1 RETURNING k,p,"a.b"',
               "UPDATE 1", [['1', shape(3, '1', 5, quoted), '2']])
        simple('UPDATE field_writes_v41 SET p.t=\'ok  \',p.d.a=NULL,"a.b"=DEFAULT WHERE k=1 RETURNING k,p,"a.b"',
               "UPDATE 1", [['1', shape(3, 'ok  ', None, quoted), '44']])
        binary_note(pair_oid, leaf_oid)

        snapshot = 'SELECT k,p,"a.b" FROM field_writes_v41 ORDER BY k'
        expected = [['1', shape(3, 'ok  ', None, quoted), '44'], ['2', shape(None, 'done', 7, None), '8']]
        simple("BEGIN", "BEGIN", tx=b"T")
        simple("SAVEPOINT unchanged", "SAVEPOINT", tx=b"T")
        simple("UPDATE field_writes_v41 SET p.d.a=k+100 WHERE true", "UPDATE 2", tx=b"T")
        simple("ROLLBACK TO unchanged", "ROLLBACK", tx=b"T")
        simple("SAVEPOINT invalid_length", "SAVEPOINT", tx=b"T")
        simple("UPDATE field_writes_v41 SET p.t=CASE WHEN k=1 THEN 'pass' ELSE 'toolong' END", error="22001", tx=b"E")
        simple("ROLLBACK TO invalid_length", "ROLLBACK", tx=b"T")
        simple(snapshot, "SELECT 2", expected, tx=b"T")
        simple("COMMIT", "COMMIT")
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
        simple(identity, "SELECT 1", [[str(table_oid), str(pair_oid), str(leaf_oid)]])
        simple(snapshot, "SELECT 2", expected)
        print("Composite field assignment order, NULL records, binary results, atomicity and restart verified.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            try:
                client.simple_query(sock, "ROLLBACK")
                if table_made: simple("DROP TABLE field_writes_v41", "DROP TABLE")
                if pair_made: simple("DROP TYPE field_pair_v41", "DROP TYPE")
                if leaf_made: simple("DROP TYPE field_leaf_v41", "DROP TYPE")
                if seq_made: simple("DROP SEQUENCE field_seq_v41", "DROP SEQUENCE")
            finally:
                sock.close()


if __name__ == "__main__":
    main()
