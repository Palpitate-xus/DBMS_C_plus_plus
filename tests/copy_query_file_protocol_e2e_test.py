#!/usr/bin/env python3
"""Query COPY to server files. --reference18 needs a local PostgreSQL server."""
from pathlib import Path
import tempfile
import struct
import uuid

from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def main():
    review = Review('COPY_QUERY_FILE')
    client = review.client
    table = 'copy_query_' + uuid.uuid4().hex
    reader = table + '_reader'
    checks = 0

    def command(sql, tag=None, *, state=None, extended=False, ready=b'I'):
        nonlocal checks
        sock = review.sock
        if extended:
            sock.sendall(client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                         client.typed(b'B', bytes(8)) + client.typed(b'E', bytes(5)) +
                         client.typed(b'S', b''))
            messages = client.read_until_ready(sock)
            assert messages[:2] == [(b'1', b''), (b'2', b'')], (sql, messages)
            messages = messages[2:]
        else:
            messages = client.simple_query(sock, sql)
        if sql.startswith(("SET ROLE ", "RESET ROLE")):
            status = b"off" if tag == "SET" else b"on"
            assert messages[1] == (b"S", b"is_superuser\0" + status + b"\0"), messages
            messages.pop(1)
        if state:
            assert [k for k, _ in messages] == [b'E', b'Z'], (sql, messages)
            assert review.runner.decode_wire_result(messages)[1] == state, (sql, messages, state)
            assert messages[-1] == (b'Z', ready), messages
        else:
            assert messages == [(b'C', tag.encode() + b'\0'), (b'Z', ready)], (sql, messages, tag)
        checks += 1

    def export(query, options, expected, count, *, extended=False, ready=b'I'):
        nonlocal checks
        sql = f"COPY ({query}) TO '{path}' {options}"
        command(sql, 'COPY ' + str(count), extended=extended, ready=ready)
        actual = path.read_bytes()
        assert actual == expected, (sql, actual[:150], expected[:150])
        # The client receives only the command tag for a file export. A
        # separate STDOUT stream must contain exactly the same file bytes.
        reply = client.simple_query(review.sock, f'COPY ({query}) TO STDOUT {options}')
        assert reply[0][0] == b'H' and reply[-3:] == [
            (b'c', b''), (b'C', f'COPY {count}\0'.encode()), (b'Z', ready)], (sql, reply[-3:])
        assert b''.join(data for k, data in reply if k == b'd') == expected, sql
        checks += 1

    try:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'result.bin'
            command(f'CREATE TABLE {table}(id integer PRIMARY KEY, t text)', 'CREATE TABLE')
            command(f"""INSERT INTO {table} VALUES
                        (1,'a,b'), (2,NULL), (3,''), (4,'京\tline\n"q"'), (5,'NULL')""", 'INSERT 0 5')
            selected = f'SELECT id+10 AS n, t FROM {table} WHERE id>=2 ORDER BY id DESC'
            text = '15\tNULL\n14\t京\\tline\\n"q"\n13\t\n12\t\\N\n'.encode()
            csv = 'n|t\n"15"|"NULL"\n"14"|"京\tline\n""q"""\n"13"|\n"12"|NULL\n'.encode()
            data = [b'NULL', '京\tline\n"q"'.encode(), b'', None]
            binary = HEADER + b''.join(row(integer(15-i), v) for i, v in enumerate(data)) + TRAILER
            for extended in (False, True):
                export(selected, '', text, 4, extended=extended)
                export(selected, "WITH (FORMAT csv, HEADER, NULL 'NULL', DELIMITER '|', FORCE_QUOTE(n))",
                       csv, 4, extended=extended)
                export(selected, '(FORMAT binary)', binary, 4, extended=extended)
                export(f'SELECT id AS "col,1", t FROM {table} WHERE id<0',
                       '(FORMAT csv, HEADER)', b'"col,1",t\n', 0, extended=extended)
                export(f'SELECT id FROM {table} WHERE id<0', '(FORMAT binary)',
                       HEADER + TRAILER, 0, extended=extended)
                export("VALUES (1,'a);b'::text),(2,'c'::text)", '(HEADER)',
                       b'column1\tcolumn2\n1\ta);b\n2\tc\n', 2, extended=extended)
                export("SELECT '2001-01-02 01:02:03.500+00'::timestamptz AS z", '',
                       b'2001-01-02 01:02:03.5+00\n', 1, extended=extended)
                export("SELECT '(1,2)'::point AS pt", '', b'(1,2)\n', 1, extended=extended)
                export("SELECT '(1,2)'::point AS pt", '(FORMAT binary)',
                       HEADER + row(struct.pack('!dd', 1, 2)) + TRAILER, 1, extended=extended)
                export("SELECT '127.0.0.1'::inet", '(FORMAT binary)',
                       HEADER + row(bytes.fromhex("022000047f000001")) + TRAILER, 1, extended=extended)
                if review.server:
                    for query, options in [
                            (f'UPDATE {table} SET id=id+10 RETURNING id', ''),
                            (f'SELECT id FROM {table} FOR UPDATE', ''),
                            ("SELECT '<x/>'::xml", '(FORMAT binary)')]:
                        path.write_bytes(b'keep')
                        command(f"COPY ({query}) TO '{path}' {options}", state='0A000', extended=extended)
                        assert path.read_bytes() == b'keep', query
                for query, options, error in [
                        (f'SELECT missing FROM {table}', '', '42703'),
                        (f'SELECT * FROM {table}_missing', '', '42P01'),
                        (selected, '(FORMAT csv, FORCE_QUOTE(missing))', '42703'),
                        ('SELECT 1/0', '', '22012')]:
                    path.write_bytes(b'keep')
                    command(f"COPY ({query}) TO '{path}' {options}", state=error, extended=extended)
                    assert path.read_bytes() == b'keep', query
                command(f"COPY ({selected}) TO 'relative.out'", state='42602', extended=extended)
                command(f"COPY ({selected}) TO '{directory}'", state='42809', extended=extended)
                command(f"COPY ({selected}) TO '{directory}/missing/out'", state='58P01', extended=extended)

            command('BEGIN READ ONLY', 'BEGIN', ready=b'T')
            export(f'WITH items AS (SELECT id,t FROM {table} WHERE id<=2) '
                   'SELECT id,t FROM items ORDER BY id', '(FORMAT csv, HEADER, FORCE_QUOTE *)',
                   b'id,t\n"1","a,b"\n"2",\n', 2, extended=True, ready=b'T')
            command('ROLLBACK', 'ROLLBACK')

            command(f'CREATE ROLE {reader}', 'CREATE ROLE')
            command(f'GRANT SELECT ON {table} TO {reader}', 'GRANT')
            command(f'SET ROLE {reader}', 'SET')
            path.write_bytes(b'keep')
            for extended in (False, True):
                command(f"COPY ({selected}) TO '{path}'", state='42501', extended=extended)
                assert path.read_bytes() == b'keep'
            command('RESET ROLE', 'RESET')
            command(f'REVOKE SELECT ON {table} FROM {reader}', 'REVOKE')
            command(f'DROP ROLE {reader}', 'DROP ROLE')

            command('BEGIN', 'BEGIN', ready=b'T')
            command(f"INSERT INTO {table} VALUES(6,'uncommitted')", 'INSERT 0 1', ready=b'T')
            export(f'SELECT t FROM {table} WHERE id=6', '', b'uncommitted\n', 1, ready=b'T')
            command('ROLLBACK', 'ROLLBACK')
            assert path.read_bytes() == b'uncommitted\n'
            command('BEGIN', 'BEGIN', ready=b'T')
            command('SAVEPOINT before_export', 'SAVEPOINT', ready=b'T')
            command(f"COPY (SELECT 10/(2-id) FROM {table}) TO '{path}'",
                    state='22012', ready=b'E', extended=True)
            command('ROLLBACK TO before_export', 'ROLLBACK', ready=b'T')
            command('COMMIT', 'COMMIT')
            if review.server:
                command('BEGIN', 'BEGIN', ready=b'T')
                command(f"DELETE FROM {table} WHERE id=2", 'DELETE 1', ready=b'T')
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server['sock']
            export(selected, '(FORMAT binary)', binary, 4)
            print('COPY_QUERY_FILE passed', checks, 'checks')
    finally:
        if not review.server:
            client.simple_query(review.sock, 'ROLLBACK')
            client.simple_query(review.sock, 'RESET ROLE')
            client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}')
            client.simple_query(review.sock, f'DROP ROLE IF EXISTS {reader}')
        review.close()


if __name__ == '__main__':
    main()
