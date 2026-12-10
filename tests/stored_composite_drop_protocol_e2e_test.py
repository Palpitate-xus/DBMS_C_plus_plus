#!/usr/bin/env python3
"""Check untagged and multiple tagged row layouts when a field name is reused."""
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
    upgrade = os.environ.get("DBMS_COMPOSITE_DROP_UPGRADE_FROM")
    destination = runner.DBMS_MAIN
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

    rec, table = "drop_record_v46", "drop_rows_v46"
    alter = f"ALTER TYPE {rec} "
    all_rows = f"SELECT k,p FROM {table} ORDER BY k"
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

    def create(kind, name, definition):
        sql(f"CREATE {kind} {name} {definition}", f"CREATE {kind}")
        created.append((kind, name))

    def drop(kind, name):
        sql(f"DROP {kind} {name}", f"DROP {kind}")
        created.remove((kind, name))

    def restart():
        nonlocal sock
        runner.restart_ours_after_crash(server, c)
        sock = server["sock"]

    def fields(live, dead):
        query = ("SELECT attnum,attname,atttypid FROM pg_attribute WHERE attrelid="
                 f"(SELECT typrelid FROM pg_type WHERE oid={oid}::oid) AND attnum>0 AND ")
        sql(query + "NOT attisdropped ORDER BY attnum", f"SELECT {len(live)}",
            [[str(n), name, str(field_type)] for n, name, field_type in live])
        sql(query + "attisdropped ORDER BY attnum", f"SELECT {len(dead)}",
            [[str(i), f"........pg.dropped.{i}........", '0'] for i in dead])

    def binary(key, text, old, score):
        query = f"SELECT p FROM {table} WHERE k={key}".encode()
        send = c.typed
        sock.sendall(send(b"P", b"\0" + query + b"\0\0\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) +
                     send(b"D", b"P\0") + send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = c.read_until_ready(sock)
        assert [k for k, _ in packets] == [b"1", b"2", b"T", b"D", b"C", b"Z"], packets
        assert c.row_description_fields([packets[2]]) == [(b"p", table_oid, 2, oid, -1, -1, 1)]
        payload = binary_record((25, text.encode()), (23, None if old is None else int4(old)),
                                (20, None if score is None else struct.pack("!q", score)))
        assert packets[3:] == [(b"D", struct.pack("!H", 1) + binary_field(payload)),
                               (b"C", b"SELECT 1\0"), (b"Z", b"I")], packets

    def check_copy(expected):
        packets = c.simple_query(sock, f"COPY ({all_rows}) TO STDOUT WITH (FORMAT csv)")
        assert packets[0][0] == b"H" and packets[-2:] == [(b"C", f"COPY {len(expected)}\0".encode()), (b"Z", b"I")], packets
        data = b"".join(payload for kind, payload in packets if kind == b"d").decode()
        assert list(csv.reader(io.StringIO(data))) == [[key, val or ""] for key, val in expected]

    escaped = '  café, "x"\\  '
    text_expr = "'  café, \"x\"' || chr(92) || '  '"
    long_note = 'q' * 1017
    reused = 'ADD ATTRIBUTE old integer, DROP ATTRIBUTE old'
    try:
        create('TYPE', rec, 'AS (old integer, kept text)')
        create('TABLE', table, f'(k int PRIMARY KEY,p {rec},stamp int)')
        identity = f"SELECT '{table}'::regclass::oid,'{rec}'::regtype::oid"
        table_oid, oid = map(int, sql(identity, 'SELECT 1')[0])
        sql(f"INSERT INTO {table} VALUES (1,ROW(7,{text_expr})::{rec},1),(2,ROW(8,'')::{rec},1),(3,NULL,1)", 'INSERT 0 3')
        sql(alter + 'ADD ATTRIBUTE flag boolean', 'ALTER TYPE')
        sql(f"INSERT INTO {table} VALUES (4,ROW(19,'was wide',true)::{rec},1)", 'INSERT 0 1')
        before = [['1',record_text('7',escaped,None)],['2',record_text('8','',None)],['3',None],
                  ['4',record_text('19','was wide','t')]]
        sql(all_rows, 'SELECT 4', before, [23,oid])
        if upgrade:
            server['process'].args[0] = destination
            restart()

        sql('BEGIN', 'BEGIN', tx=b'T')
        sql(all_rows, 'SELECT 4', before, [23,oid], tx=b'T')
        sql('SAVEPOINT before_drop', 'SAVEPOINT', tx=b'T')
        sql(alter + reused, 'ALTER TYPE', tx=b'T')
        first = [['1',record_text(escaped,None,None)],['2',record_text('',None,None)],['3',None],
                 ['4',record_text('was wide','t',None)]]
        sql(all_rows, 'SELECT 4', first, [23,oid], tx=b'T')
        sql(f"INSERT INTO {table} VALUES (5,ROW('abandoned',false,99)::{rec},5)", 'INSERT 0 1', tx=b'T')
        sql('ROLLBACK TO before_drop', 'ROLLBACK', tx=b'T')
        sql(all_rows, 'SELECT 4', before, [23,oid], tx=b'T')
        sql(alter + reused, 'ALTER TYPE', tx=b'T')
        sql('COMMIT', 'COMMIT')
        fields([(2,'kept',25),(3,'flag',16),(4,'old',23)], [1])
        sql(all_rows, 'SELECT 4', first, [23,oid])
        sql(f"UPDATE {table} SET stamp=2 WHERE k=1 RETURNING p", 'UPDATE 1', [first[0][1:]], [oid])
        sql(f"UPDATE {table} SET p.old=55 WHERE k=2 RETURNING p", 'UPDATE 1', [[record_text('',None,'55')]], [oid])
        # This textual record occupies all 1024 bytes of the existing SQL
        # storage allowance. The physical generation marker must not be cut.
        sql(f"INSERT INTO {table} VALUES (5,ROW(repeat('q',1017),true,84)::{rec},5)", 'INSERT 0 1')
        assert len(record_text(long_note,'t','84')) == 1024
        sql(f"SELECT p FROM {table} WHERE k=5", 'SELECT 1', [[record_text(long_note,'t','84')]], [oid])

        sql(alter + 'DROP ATTRIBUTE flag, ADD ATTRIBUTE score bigint', 'ALTER TYPE')
        sql(alter + 'RENAME ATTRIBUTE kept TO stable', 'ALTER TYPE')
        sql(f"INSERT INTO {table} VALUES (6,ROW('next',21,30000000000)::{rec},6)", 'INSERT 0 1')
        final = [['1',record_text(escaped,None,None)],['2',record_text('','55',None)],['3',None],
                 ['4',record_text('was wide',None,None)],['5',record_text(long_note,'84',None)],
                 ['6',record_text('next','21','30000000000')]]
        fields([(2,'stable',25),(4,'old',23),(5,'score',20)], [1,3])
        sql(all_rows, 'SELECT 6', final, [23,oid])
        sql(f"SELECT (p).old FROM {table} WHERE k=4", 'SELECT 1', [[None]], [23])
        sql(f"SELECT (p).flag FROM {table}", None, error='42703')
        binary(1, escaped, None, None)
        binary(5, long_note, 84, None)
        binary(6, 'next', 21, 30000000000)
        check_copy(final)

        # A CSV import writes a new-format value. Dropping an ordinary table
        # column before it changes its table ordinal, not its record layout.
        create('TABLE', 'drop_import_v46', f'(k int PRIMARY KEY, spacer int, p {rec})')
        sock.sendall(c.typed(b'Q', b'COPY drop_import_v46 FROM STDIN WITH (FORMAT csv)\0'))
        response = c.read_message(sock)
        assert response[0] == b'G', response
        sock.sendall(c.typed(b'd', b'1,8,"(imported,61,)"\n') + c.typed(b'c', b''))
        assert c.read_until_ready(sock) == [(b'C', b'COPY 1\0'), (b'Z', b'I')]
        sql('ALTER TABLE drop_import_v46 DROP COLUMN spacer', 'ALTER TABLE')
        sql('SELECT k,p FROM drop_import_v46', 'SELECT 1', [['1','(imported,61,)']], [23,oid])

        if server:
            restart()
            sql(all_rows, 'SELECT 6', final, [23,oid])
            sql('BEGIN', 'BEGIN', tx=b'T')
            sql(alter + 'DROP ATTRIBUTE old', 'ALTER TYPE', tx=b'T')
            sql(f"INSERT INTO {table} VALUES (7,ROW('crash',NULL)::{rec},7)", 'INSERT 0 1', tx=b'T')
            restart()
        sql(identity, 'SELECT 1', [[str(table_oid), str(oid)]])
        fields([(2,'stable',25),(4,'old',23),(5,'score',20)], [1,3])
        sql(all_rows, 'SELECT 6', final, [23,oid])
        sql('SELECT k,p FROM drop_import_v46', 'SELECT 1', [['1','(imported,61,)']], [23,oid])

        create('TYPE', 'drop_empty_v46', 'AS (a int)')
        create('TABLE', 'drop_empty_rows_v46', '(k int,p drop_empty_v46)')
        sql("INSERT INTO drop_empty_rows_v46 VALUES (1,'(9)'),(2,NULL)", 'INSERT 0 2')
        sql('ALTER TYPE drop_empty_v46 DROP ATTRIBUTE a', 'ALTER TYPE')
        sql("INSERT INTO drop_empty_rows_v46 VALUES (3,'()')", 'INSERT 0 1')
        sql('SELECT k,p FROM drop_empty_rows_v46 ORDER BY k', 'SELECT 3', [['1','()'],['2',None],['3','()']])
        sql('ALTER TYPE drop_empty_v46 ADD ATTRIBUTE a integer', 'ALTER TYPE')
        sql('SELECT k,(p).a FROM drop_empty_rows_v46 ORDER BY k', 'SELECT 3', [['1',None],['2',None],['3',None]])
        if server:
            create('VIEW', 'drop_dependent_v46', f'AS SELECT (p).stable FROM {table}')
            sql(alter + 'DROP ATTRIBUTE stable', None, error='0A000')
            drop('VIEW', 'drop_dependent_v46')
            sql(all_rows, 'SELECT 6', final, [23,oid])
        print('Stored drops, same-name additions, historical layouts and recovery verified.')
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
