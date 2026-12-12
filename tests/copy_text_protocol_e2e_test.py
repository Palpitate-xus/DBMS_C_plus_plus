#!/usr/bin/env python3
"""Compare text COPY file and wire input. --reference18 needs a local PG server."""
from pathlib import Path
import tempfile
import uuid

from compat.numeric_type_review import Review


def main():
    review = Review("COPY_TEXT")
    client = review.client
    table = 'copy_text_' + uuid.uuid4().hex
    checked = 0

    def query(sql, expected=None):
        result = review.runner.decode_wire_result(client.simple_query(review.sock, sql))
        assert result[1] is None, (sql, result)
        if expected is not None:
            assert result[0] == expected, (sql, result[0], expected)

    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / 'input.txt'

        def load(mode, data, rows, options='', error=None, ready=b'I', columns=''):
            nonlocal checked
            source = f"'{path}'" if mode == 'file' else 'STDIN'
            sql = f"COPY {table}{columns} FROM {source} (FORMAT text{options})"
            sock = review.sock
            if mode == 'file':
                path.write_bytes(data)
                reply = client.simple_query(sock, sql)
            else:
                if mode == 'extended':
                    sock.sendall(client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                                 client.typed(b'B', bytes(8)) + client.typed(b'E', bytes(5)))
                    assert client.read_message(sock) == (b'1', b'')
                    assert client.read_message(sock) == (b'2', b'')
                else:
                    sock.sendall(client.typed(b'Q', sql.encode() + b'\0'))
                response = client.read_message(sock)
                assert response == (b'G', b'\0\0\2' + bytes(4)), (sql, response)
                # Split inside every escape, CRLF and multibyte character.
                chunks = [client.typed(b'd', bytes([ch])) for ch in data]
                sock.sendall(b''.join(chunks) + client.typed(b'c', b'') +
                             (client.typed(b'S', b'') if mode == 'extended' else b''))
                reply = client.read_until_ready(sock)
            if error:
                assert [k for k, _ in reply] == [b'E', b'Z'], (sql, data[:80], reply)
                assert review.runner.decode_wire_result(reply)[1] == error, (sql, data[:80], reply)
                assert reply[-1] == (b'Z', ready)
            else:
                assert reply == [(b'C', f'COPY {len(rows)}\0'.encode()), (b'Z', ready)], (sql, reply)
            if ready == b'I':
                query(f'SELECT * FROM {table} ORDER BY id', rows)
                if rows:
                    query(f'TRUNCATE {table}')
            checked += 1

        try:
            query(f'CREATE TABLE {table}(id integer PRIMARY KEY, "item|name" text DEFAULT \'fallback\')')
            match = ', HEADER MATCH'
            for mode in ('file', 'simple', 'extended'):
                load(mode, b'id\titem|name\r\n1\tfirst\r\n2\t\\N\r\n3\t', [
                    ['1', 'first'], ['2', None], ['3', '']], match)
                load(mode, b'item\\|name|id\rleft\\|right|1\rauto|2\rnil|3\r',
                     [['1', 'left|right'], ['2', 'fallback'], ['3', None]],
                     match + ", DELIMITER '|', DEFAULT 'auto', NULL 'nil'", columns='("item|name",id)')
                load(mode, b'ignore\tall\tthese\r1\tok\r', [['1', 'ok']], ', HEADER')
                load(mode, b'skip me\n1\tvalue\n', [['1', 'value']], ', HEADER true')
                load(mode, b'1\tone\n', [['1', 'one']], ', HEADER false')
                load(mode, b'', [], ', HEADER')
                load(mode, b'id\titem|name', [], match)
                load(mode, b'\\151d\titem|name\n1\tcaf\xc3\xa9\n', [['1', 'café']], match)
                load(mode, b'1\ta\\\nb\n2\tc\\\rd\n3\tx\\\ty\n4\t\\\\\n', [
                    ['1', 'a\nb'], ['2', 'c\rd'], ['3', 'x\ty'], ['4', '\\']])
                load(mode, b'1\t\\501\\x42\\xg\n2\t\\303\\251\n3\tend\\', [
                    ['1', 'ABxg'], ['2', 'é'], ['3', 'end']])
                load(mode, b'1\t\\\\.\r\n\\.\r\n2\tskip\r\n', [['1', '\\.']])
                load(mode, b'id\titem|name\nbad\tfail\n1\tok\n', [['1', 'ok']],
                     match + ', ON_ERROR ignore, LOG_VERBOSITY silent')
                for invalid in (b'', b'id\n', b'item|name\tid\n', b'id\titem|name\textra\n',
                                b'id\t\\N\n', b'id\titem|name\r\n1\tx\n'):
                    load(mode, invalid, [], match, '22P04')
                for invalid in (b'\\.\n', b'bad\\.data\n', b'bad\\.\n', b'x\r\n'):
                    load(mode, b'1\tok\n2\t' + invalid, [], error='22P04')
                for invalid in (b'\xff', b'\x00', b'\\x00', b'\\000', b'\\400', b'\\377', b'\xc3'):
                    load(mode, b'1\tok\n2\t' + invalid + b'\n', [], error='22021')
                load(mode, b'invalid\xff\n1\tok\n', [], ', HEADER', '22021')
                query('BEGIN')
                query(f'INSERT INTO {table} VALUES(99,\'keep\')')
                query('SAVEPOINT before_load')
                load(mode, b'id\titem|name\n1\tok\n2\tinvalid\\000\n', [], match, '22021', b'E')
                query('ROLLBACK TO SAVEPOINT before_load')
                query('COMMIT')
                query(f'SELECT * FROM {table}', [['99', 'keep']])
                query(f'TRUNCATE {table}')

            for tail, expected in [(b'\\\nend\n', '\nend'), (b'\r\n', ''), ('京\n'.encode(), '京')]:
                raw = b'x' * 65533
                load('file', b'1\t' + raw + tail, [['1', raw.decode() + expected]])
            for delimiter in ('n', '0', '.', 'x'):
                sql = f"COPY {table} TO STDOUT (DELIMITER '{delimiter}')"
                result = review.runner.decode_wire_result(client.simple_query(review.sock, sql))
                assert result[1] == '22023', (sql, result)

            if review.server:
                path.write_bytes(b'id\titem|name\r1\tstored\\ntext\r')
                query(f"COPY {table} FROM '{path}' (FORMAT text, HEADER MATCH)")
                query('BEGIN')
                load('extended', b'id\titem|name\n2\tuncommitted\n', [['2', 'uncommitted']], match,
                     ready=b'T')
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server['sock']
                query(f'SELECT * FROM {table}', [['1', 'stored\ntext']])
            print('COPY_TEXT passed', checked, 'loads')
        finally:
            if not review.server:
                client.simple_query(review.sock, 'ROLLBACK')
                client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}')
            review.close()


if __name__ == '__main__':
    main()
