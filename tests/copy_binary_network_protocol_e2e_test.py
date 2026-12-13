#!/usr/bin/env python3
"""Binary COPY of network values. Use --reference18 with local PostgreSQL 18.6."""
from ipaddress import ip_address
from pathlib import Path
import tempfile
import uuid

from array_binary_result_protocol_e2e_test import binary_array
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, integer, row


def ip(address, bits, cidr=False):
    raw = ip_address(address).packed
    return bytes([2 if len(raw) == 4 else 3, bits, int(cidr), len(raw)]) + raw


def main():
    review = Review('COPY_BINARY_NETWORK')
    table = 'addr_' + uuid.uuid4().hex
    wire = BinaryCopy(review, table)
    command, load, export = wire.command, wire.load, wire.export
    ordered = f'(SELECT * FROM {table} ORDER BY id)'
    short = bytes.fromhex('001122334455')
    long = bytes.fromhex('001122fffe334455')
    cases = [
        ('inet', 869, ip('192.0.2.93', 25), ip('2001:db8::7', 64)),
        ('cidr', 650, ip('192.0.2.128', 25, True), ip('2001:db8:0:0:8000::', 65, True)),
        ('macaddr', 829, short, bytes(6)),
        ('macaddr8', 774, long, bytes.fromhex('aa00001122334455')),
    ]
    try:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'addr.bin'
            for typ, oid, a, b in cases:
                command(f'CREATE TABLE {table}(id int PRIMARY KEY, v {typ}, items {typ}[])')
                grid = binary_array(oid, [a, None, b, a], [(2, -3), (2, 0)])
                fields = [(integer(1), a, grid), (integer(2), b, binary_array(oid, [])),
                          (integer(3), None, None)]
                records = [row(*f) for f in fields]
                for extended in (False, True):
                    load(records, extended=extended)
                    export(table, records, extended=extended)
                    export(ordered, records, extended=extended)
                    export(f'{table} (v,items,id)', [row(v, items, i) for i, v, items in fields],
                           extended=extended)
                    command(f'TRUNCATE {table}')
                raw = HEADER + b''.join(records) + TRAILER
                path.write_bytes(raw)
                command(f"COPY {table} FROM '{path}' (FORMAT binary)", tag='COPY 3')
                path.unlink()
                command(f"COPY {ordered} TO '{path}' (FORMAT binary)", tag='COPY 3')
                assert path.read_bytes() == raw, typ
                command(f'TRUNCATE {table}')
                invalid = [(a[:-1], '08P01'), (a + b'x', '22P03'), (b'', '08P01')]
                if typ in ('inet', 'cidr'):
                    invalid += [(b'\4', '22P03'), (b'\2\x21', '22P03'), (b'\3\x81', '22P03'),
                                (b'\2\0\0\x10', '22P03'), (b'\3\0\0\4', '22P03'),
                                (b[:-1], '08P01'), (b'\2\0\1', '08P01')]
                if typ == 'cidr':
                    invalid += [(ip('192.0.2.129', 25), '22P03'), (ip('2001:db8::1', 65, True), '22P03')]
                for bad, state in invalid:
                    load([records[0], row(integer(4), bad, None)], state=state)
                    load([records[0], row(integer(5), None, binary_array(oid, [b, bad]))],
                         extended=True, state=state)
                    export(table, [])
                if typ != 'macaddr':
                    incoming = short if typ == 'macaddr8' else a[:2] + b'\xff' + a[3:]
                    load([row(integer(1), incoming, binary_array(oid, [incoming]))])
                    export(table, [row(integer(1), a, binary_array(oid, [a]))])
                command(f'DROP TABLE {table}')

            command(f'CREATE TABLE {table}(a inet, b cidr, c macaddr, d macaddr8)')
            command(f"""INSERT INTO {table} VALUES
                        ('::ffff:192.0.2.2','::/0','00:11:22:33:44:55',NULL),
                        (NULL,'0.0.0.0/0',NULL,'00:11:22:33:44:55')""", tag='INSERT 0 2')
            export(f'{table} (d,b,c,a)', [row(None, ip('::', 0, True), short, ip('::ffff:192.0.2.2', 128)),
                                           row(long, ip('0.0.0.0', 0, True), None, None)], width=4)
            command(f'DROP TABLE {table}')
            command(f'CREATE TABLE {table}(id int PRIMARY KEY, note text, v inet)')
            load([row(integer(1), b'initial', ip('192.0.2.1', 32))])
            command(f"UPDATE {table} SET v='2001:db8::1/96' WHERE id=1", tag='UPDATE 1')
            kept = [row(integer(1), b'initial', ip('2001:db8::1', 96))]
            export(table, kept)
            command('BEGIN', ready=b'T')
            command('SAVEPOINT before_copy', ready=b'T')
            load([row(integer(2), None, None), row(integer(3), None, b'\4')],
                 extended=True, state='22P03', ready=b'E', chunk=7)
            command('ROLLBACK TO before_copy', ready=b'T')
            command('COMMIT')
            export(ordered, kept)
            if review.server:
                command('BEGIN', ready=b'T')
                load([row(integer(4), None, ip('::1', 128))], ready=b'T')
                review.runner.restart_ours_after_crash(review.server, review.client)
                review.sock = review.server['sock']
                export(table, kept, extended=True)
        print('COPY_BINARY_NETWORK passed', wire.checks, 'checks')
    finally:
        if not review.server:
            review.client.simple_query(review.sock, 'ROLLBACK')
            review.client.simple_query(review.sock, f'DROP TABLE IF EXISTS {table}')
        review.close()


if __name__ == '__main__':
    main()
