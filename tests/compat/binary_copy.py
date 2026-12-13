"""Strict PGCOPY frame checks shared by scalar and array fixtures."""
import struct

from copy_binary_protocol_e2e_test import HEADER, TRAILER


class BinaryCopy:
    def __init__(self, review, table):
        self.review = review
        self.client = self.review.client
        self.table = table
        self.checks = 0

    def command(self, sql, *, state=None, tag=None, rows=None, ready=b'I'):
        reply = self.client.simple_query(self.review.sock, sql)
        result = self.review.runner.decode_wire_result(reply)
        assert result[1] == state and reply[-1] == (b'Z', ready), (sql, result[:3])
        if tag is not None:
            assert result[4] == tag, (sql, result[4])
        if rows is not None:
            assert result[0] == rows, (sql, result[0], rows)
        self.checks += 1

    def begin(self, sql, kind, width, extended):
        sock = self.review.sock
        if extended:
            sock.sendall(self.client.typed(b'P', b'\0' + sql.encode() + bytes(3)) +
                         self.client.typed(b'B', bytes(8)) + self.client.typed(b'E', bytes(5)) +
                         (self.client.typed(b'S', b'') if kind == b'H' else b''))
            assert self.client.read_message(sock) == (b'1', b'')
            assert self.client.read_message(sock) == (b'2', b'')
        else:
            sock.sendall(self.client.typed(b'Q', sql.encode() + b'\0'))
        response = self.client.read_message(sock)
        assert response == (kind, b'\1' + struct.pack('!h', width) + b'\0\1' * width), (sql, response)

    def load(self, records, *, extended=False, columns='', state=None, ready=b'I', chunk=1):
        sql = f'COPY {self.table}{columns} FROM STDIN (FORMAT binary)'
        self.begin(sql, b'G', 3, extended)
        data = HEADER + b''.join(records) + TRAILER
        # Default to a frame per byte, including within counts and coordinates.
        messages = b''.join(self.client.typed(b'd', data[i:i+chunk]) for i in range(0, len(data), chunk))
        self.review.sock.sendall(messages + self.client.typed(b'c', b'') +
                                 (self.client.typed(b'S', b'') if extended else b''))
        reply = self.client.read_until_ready(self.review.sock)
        if state:
            assert [k for k, _ in reply] == [b'E', b'Z'], (data[-80:], reply)
            assert self.review.runner.decode_wire_result(reply)[1] == state, (state, data[-80:], reply)
            assert reply[-1] == (b'Z', ready)
        else:
            assert reply == [(b'C', f'COPY {len(records)}\0'.encode()), (b'Z', ready)], reply
        self.checks += 1

    def export(self, target, records, *, extended=False, width=3):
        sql = f'COPY {target} TO STDOUT (FORMAT binary)'
        self.begin(sql, b'H', width, extended)
        reply = self.client.read_until_ready(self.review.sock)
        assert [k for k, _ in reply] == [b'd'] * (len(records) + 1) + [b'c', b'C', b'Z'], sql
        assert reply[-3:] == [(b'c', b''), (b'C', f'COPY {len(records)}\0'.encode()), (b'Z', b'I')]
        for i, expected in enumerate([*records, TRAILER]):
            if i == 0:
                expected = HEADER + expected
            actual = reply[i][1]
            assert actual == expected, (sql, i, actual[:200], expected[:200])
        self.checks += 1
