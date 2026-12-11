#!/usr/bin/env python3
"""Compare nested named-record changes, including an upgrade from direct-only layouts."""
import csv
import io
import os
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4, record_text


def main():
    c = runner.load_protocol_client()
    server = None
    upgrade = os.environ.get("DBMS_NESTED_COMPOSITE_UPGRADE_FROM")
    destination = os.path.abspath(runner.DBMS_MAIN)
    if "--reference18" in sys.argv:
        assert not upgrade
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        c.startup_reference(sock, user, database, password)
        runner.verify_reference_version(c, sock)
    else:
        if upgrade:
            runner.DBMS_MAIN = os.path.abspath(upgrade)
        server = runner.start_ours(c)
        sock = server["sock"]

    leaf, mid, root = "nested_leaf_v47", "nested_mid_v47", "nested_root_v47"
    sibling = f"nested_other_v47.{leaf}"
    table = "nested_rows_v47"
    all_rows = f"SELECT k,p FROM {table} ORDER BY k"
    leaf_replace = f"ALTER TYPE {leaf} DROP ATTRIBUTE n, ADD ATTRIBUTE n integer"
    created = []

    def sql(statement, tag, rows=None, oids=None, error=None, tx=b"I"):
        packets = c.simple_query(sock, statement)
        values, state, message, _, actual, types = runner.decode_wire_result(packets, include_types=True)
        assert (state, actual, packets[-1]) == (error, tag, (b"Z", tx)), (statement, state, message, packets)
        if rows is not None:
            assert values == rows, (statement, values, rows)
        if oids is not None:
            assert types == oids, (statement, types, oids)
        return values

    def create(kind, name, definition=""):
        sql(f"CREATE {kind} {name} {definition}", f"CREATE {kind}")
        created.append((kind, name))

    def drop(kind, name):
        sql(f"DROP {kind} {name}", f"DROP {kind}")
        created.remove((kind, name))

    def restart():
        nonlocal sock
        runner.restart_ours_after_crash(server, c)
        sock = server["sock"]

    def from_leaf(kept, flag, n, score=None, later=False):
        vals = (kept, flag, n)
        return record_text(*vals, score) if later else record_text(*vals)

    def row_shape(part, distinct, stamp, label):
        return record_text(record_text(part, distinct, stamp), label)

    def check_wire(result):
        statement = f"SELECT p FROM {table} WHERE k=4".encode()
        send = c.typed
        sock.sendall(send(b"P", b"\0" + statement + b"\0\0\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) + send(b"D", b"P\0") +
                     send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = c.read_until_ready(sock)
        assert [k for k, _ in packets] == [b"1", b"2", b"T", b"D", b"C", b"Z"], packets
        assert c.row_description_fields([packets[2]]) == [(b"p", table_oid, 2, root_oid, -1, -1, 1)]
        assert packets[3:] == [(b"D", struct.pack("!H", 1) + binary_field(result)),
                               (b"C", b"SELECT 1\0"), (b"Z", b"I")], packets

    def check_export(expected):
        packets = c.simple_query(sock, f"COPY ({all_rows}) TO STDOUT WITH (FORMAT csv)")
        assert packets[0][0] == b"H" and packets[-2:] == [(b"C", f"COPY {len(expected)}\0".encode()), (b"Z", b"I")], packets
        data = b"".join(payload for kind, payload in packets if kind == b"d").decode()
        assert list(csv.reader(io.StringIO(data))) == [[key, val or ""] for key, val in expected]

    note = '  café,"inner"\\  '
    note_expr = "'  café,\"inner\"' || chr(92) || '  '"
    try:
        create('SCHEMA', 'nested_other_v47')
        create('TYPE', sibling, 'AS (n int,kept text)')
        create('TYPE', leaf, 'AS (n int,kept text)')
        create('TABLE', 'nested_seed_v47', f'(k int PRIMARY KEY,p {leaf})')
        sql("INSERT INTO nested_seed_v47 VALUES (1,'(7,old top)')", 'INSERT 0 1')
        sql(f'ALTER TYPE {leaf} ADD ATTRIBUTE flag boolean', 'ALTER TYPE')
        sql(leaf_replace, 'ALTER TYPE')  # older engine tags top-level rows only
        sql(f"INSERT INTO nested_seed_v47 VALUES (2,ROW('new top',true,22)::{leaf})", 'INSERT 0 1')
        create('TYPE', mid, f'AS (part public.{leaf}, distinct_part {sibling}, stamp int)')
        create('TYPE', root, f'AS (branch {mid},label text)')
        create('TABLE', table, f'(k int PRIMARY KEY,p {root})')
        ids = (f"SELECT '{table}'::regclass::oid,'{leaf}'::regtype::oid,'{sibling}'::regtype::oid,"
               f"'{mid}'::regtype::oid,'{root}'::regtype::oid")
        table_oid, leaf_oid, alt_oid, mid_oid, root_oid = map(int, sql(ids, 'SELECT 1')[0])
        alt = record_text('5', 'other schema')
        sql(f"INSERT INTO {table} VALUES (1,ROW(ROW(ROW({note_expr},true,41)::{leaf},"
            f"ROW(5,'other schema')::{sibling},9)::{mid},'old parent')::{root}),"
            f"(2,ROW(ROW(NULL,NULL,8)::{mid},NULL)::{root}),(3,NULL)", 'INSERT 0 3')
        before = [['1',row_shape(from_leaf(note,'t','41'),alt,'9','old parent')],
                  ['2',row_shape(None,None,'8',None)],['3',None]]
        sql(all_rows, 'SELECT 3', before, [23,root_oid])
        if upgrade:
            server['process'].args[0] = destination
            restart()
            sql(all_rows, 'SELECT 3', before, [23,root_oid])

        sql('BEGIN', 'BEGIN', tx=b'T')
        sql(all_rows, 'SELECT 3', before, tx=b'T')
        sql('SAVEPOINT original_nested', 'SAVEPOINT', tx=b'T')
        sql(leaf_replace, 'ALTER TYPE', tx=b'T')
        first = [['1',row_shape(from_leaf(note,'t',None),alt,'9','old parent')],before[1],before[2]]
        sql(all_rows, 'SELECT 3', first, [23,root_oid], tx=b'T')
        sql('ROLLBACK TO original_nested', 'ROLLBACK', tx=b'T')
        sql(all_rows, 'SELECT 3', before, tx=b'T')
        sql(leaf_replace, 'ALTER TYPE', tx=b'T')
        sql('COMMIT', 'COMMIT')
        sql('SELECT k,(p).n FROM nested_seed_v47 ORDER BY k', 'SELECT 2', [['1',None],['2',None]])

        sql(f"INSERT INTO {table} VALUES (4,ROW(ROW(ROW('tagged',false,91)::{leaf},"
            f"ROW(19,'keep sibling')::{sibling},91)::{mid},'new parent')::{root})", 'INSERT 0 1')
        sql(f"UPDATE {table} SET p.branch.part.n=51 WHERE k=1 RETURNING ((p).branch).part",
            'UPDATE 1', [[from_leaf(note,'t','51')]], [leaf_oid])
        sql(f'ALTER TYPE {mid} ADD ATTRIBUTE stamp integer, DROP ATTRIBUTE stamp', 'ALTER TYPE')
        sql(f'ALTER TYPE {leaf} ADD ATTRIBUTE score bigint', 'ALTER TYPE')
        final = [['1',row_shape(from_leaf(note,'t','51',None,True),alt,None,'old parent')],
                 ['2',row_shape(None,None,None,None)],['3',None],
                 ['4',row_shape(from_leaf('tagged','f','91',None,True),record_text('19','keep sibling'),None,'new parent')]]
        sql(all_rows, 'SELECT 4', final, [23,root_oid])
        sql(f'SELECT (((p).branch).part).n,(((p).branch).distinct_part).n,((p).branch).stamp FROM {table} WHERE k=1',
            'SELECT 1', [['51','5',None]], [23,23,23])
        main_wire = binary_record((25,b'tagged'),(16,b'\0'),(23,int4(91)),(20,None))
        alt_wire = binary_record((23,int4(19)),(25,b'keep sibling'))
        mid_wire = binary_record((leaf_oid,main_wire),(alt_oid,alt_wire),(23,None))
        check_wire(binary_record((mid_oid,mid_wire),(25,b'new parent')))
        check_export(final)

        if server:
            restart()
            sql(all_rows, 'SELECT 4', final, [23,root_oid])
            sql('BEGIN', 'BEGIN', tx=b'T')
            sql(f'ALTER TYPE {leaf} DROP ATTRIBUTE kept', 'ALTER TYPE', tx=b'T')
            sql(f"UPDATE {table} SET p.branch.part.n=52 WHERE k=1", 'UPDATE 1', tx=b'T')
            restart()
            # Both paths reach the same container. A permitted direct member
            # must not silence an unsupported array/domain member elsewhere.
            create('DOMAIN', 'nested_domain_v47', f'AS {leaf}')
            for kind, other_type in [('array', f'{leaf}[]'), ('domain', 'nested_domain_v47')]:
                wrapper = f'nested_mixed_{kind}_v47'
                rows = wrapper + '_rows'
                create('TYPE', wrapper, f'AS (ok {leaf}, not_supported {other_type})')
                create('TABLE', rows, f'(p {wrapper})')
                sql(f'ALTER TYPE {leaf} ADD ATTRIBUTE should_fail bigint', None, error='0A000')
                drop('TABLE', rows)
                drop('TYPE', wrapper)
        sql(ids, 'SELECT 1', [[str(x) for x in (table_oid,leaf_oid,alt_oid,mid_oid,root_oid)]])
        sql(all_rows, 'SELECT 4', final, [23,root_oid])
        print('Nested layouts, distinct type identities, wire data and recovery verified.')
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                c.simple_query(sock, 'ROLLBACK')
                while created:
                    drop(*created[-1])
            finally:
                sock.close()


if __name__ == '__main__':
    main()
