#!/usr/bin/env python3
"""Check COPY table and query bytes against the same PostgreSQL 18.6 fixtures."""
import csv
import io
from pathlib import Path
import tempfile
import uuid

from compat.numeric_type_review import Review


def main():
    review = Review('COPY_OUTPUT')
    client = review.client
    table = 'out_' + uuid.uuid4().hex
    checks = 0

    def command(sql):
        messages = client.simple_query(review.sock, sql)
        assert review.runner.decode_wire_result(messages)[1] is None, (sql[:100], messages[:1])
        return messages

    def check(source, options, expected, count, extended=False, ready=b'I'):
        nonlocal checks
        for target in ('STDOUT', f"'{path}'"):
            sql = f'COPY {source} TO {target} ({options})'
            if extended:
                sock = review.sock
                sock.sendall(client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                             client.typed(b'B', bytes(8)) + client.typed(b'E', bytes(5)) +
                             client.typed(b'S', b''))
                messages = client.read_until_ready(sock)
                assert messages[:2] == [(b'1', b''), (b'2', b'')], (sql, messages[:2])
                messages = messages[2:]
            else:
                messages = command(sql)
            assert messages[-2:] == [(b'C', f'COPY {count}\0'.encode()), (b'Z', ready)], sql
            if target == 'STDOUT':
                assert messages[0][0] == b'H' and messages[-3] == (b'c', b''), sql
                assert all(k == b'd' for k, _ in messages[1:-3]), sql
                actual = b''.join(body for _, body in messages[1:-3])
            else:
                assert len(messages) == 2, sql
                actual = path.read_bytes()
                path.unlink()
            assert actual == expected, (sql, len(actual), actual[:140], len(expected), expected[:140])
            checks += 1

    geometry = ['(1,2)', '[(3,4),(5,6)]', '[(1,2),(3,4)]', '(3,4),(1,2)',
                '((1,2),(3,4),(5,6))', '{1,-1,2}', '<(1,2),3>']
    payload = 'x' * 65535 + '京|end\r\n"quoted"\\' + '\t' * 64

    def verify(summer, winter, extended, ready=b'I'):
        fields = [summer, winter, *geometry, payload, 'infinity', '-infinity', None, None]
        text = '|'.join(r'\N' if v is None else v.replace('\\', r'\\').replace('|', r'\|')
                        .replace('\r', r'\r').replace('\n', r'\n').replace('\t', r'\t')
                        for v in fields) + '\n'
        out = io.StringIO()
        csv.writer(out, lineterminator='\n').writerow(fields)
        for source in (table, f'(SELECT * FROM {table})'):
            check(source, "FORMAT text, DELIMITER '|'", text.encode(), 1, extended, ready)
            check(source, 'FORMAT csv', out.getvalue().encode(), 1, extended, ready)
        check(f'{table} (p, winter, summer)', 'FORMAT csv, HEADER, FORCE_QUOTE (summer)',
              f'p,winter,summer\n"(1,2)",{winter},"{summer}"\n'.encode(), 1, extended, ready)

    try:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'out'
            command(f"""CREATE TABLE {table} (
                summer timestamptz, winter timestamptz, p point, s lseg, h path, b box,
                g polygon, l line, c circle, v text, pos timestamptz, neg timestamptz,
                no_time timestamptz, no_point point)""")
            command(f"""INSERT INTO {table} VALUES (
                '2023-07-04 14:15:16.123+00','2024-12-13 13:14:15.456789+00',
                '(1.0,2.0)','[(3,4),(5,6)]','[(1,2),(3,4)]','(1,2),(3,4)',
                '((1,2),(3,4),(5,6))','{{1,-1,2}}','<(1,2),3>','{payload}',
                'infinity','-infinity',NULL,NULL)""")
            command("SET TIME ZONE 'America/New_York'")
            verify('2023-07-04 10:15:16.123-04', '2024-12-13 08:14:15.456789-05', False)
            # Read the exported offsets from a session with a different zone.
            for fmt in ('text', 'csv'):
                command("SET TIME ZONE 'America/New_York'")
                command(f"COPY {table} TO '{path}' (FORMAT {fmt})")
                command("SET TIME ZONE 'UTC'")
                command('BEGIN')
                command(f'DELETE FROM {table}')
                command(f"COPY {table} FROM '{path}' (FORMAT {fmt})")
                path.unlink()
                verify('2023-07-04 14:15:16.123+00', '2024-12-13 13:14:15.456789+00', False, b'T')
                command('ROLLBACK')
            command("SET TIME ZONE 'Asia/Kathmandu'")
            command('BEGIN')
            verify('2023-07-04 20:00:16.123+05:45', '2024-12-13 18:59:15.456789+05:45', True, b'T')
            command(f'DELETE FROM {table}')
            check(table, 'FORMAT text', b'', 0, ready=b'T')
            command('ROLLBACK')
            command("SET TIME ZONE 'America/New_York'")
            verify('2023-07-04 10:15:16.123-04', '2024-12-13 08:14:15.456789-05', True)
            if review.server:
                command('BEGIN')
                command(f'DELETE FROM {table}')
                review.runner.restart_ours_after_crash(review.server, client)
                review.sock = review.server['sock']
                command("SET TIME ZONE 'UTC'")
                verify('2023-07-04 14:15:16.123+00', '2024-12-13 13:14:15.456789+00', False)
            command(f'DROP TABLE {table}')
            command(f'CREATE TABLE {table}(note text, a inet, b cidr, c macaddr, d macaddr8)')
            command(f"""INSERT INTO {table} VALUES
                        ('one', '2001:db8::7/64', '192.0.2.0/25', '00:11:22:33:44:55', NULL),
                        ('two', NULL, '::/0', NULL, '00:11:22:33:44:55')""")
            text = (b'2001:db8::7/64\t192.0.2.0/25\t00:11:22:33:44:55\t\\N\n'
                    b'\\N\t::/0\t\\N\t00:11:22:ff:fe:33:44:55\n')
            quoted = (b':"2001:db8::7/64":"192.0.2.0/25":"00:11:22:33:44:55"\n'
                      b'"00:11:22:ff:fe:33:44:55"::"::/0":\n')
            for extended in (False, True):
                for cols, fmt, expected in [('a,b,c,d', 'FORMAT text', text),
                                            ('d,a,b,c', "FORMAT csv, DELIMITER ':', FORCE_QUOTE(b)", quoted)]:
                    check(f'{table} ({cols})', fmt, expected, 2, extended)
                    check(f'(SELECT {cols} FROM {table} ORDER BY note)', fmt, expected, 2, extended)
        print('COPY_OUTPUT passed', checks, 'checks')
    finally:
        if not review.server:
            client.simple_query(review.sock, 'ROLLBACK')
            client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}')
        review.close()


if __name__ == '__main__':
    main()
