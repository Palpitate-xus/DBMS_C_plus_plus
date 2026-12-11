#!/usr/bin/env python3
"""Verify physical column/item reads with checksum-valid private test pages."""
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import struct
import subprocess
import time

from compat import pg_diff_runner as runner
from array_binary_result_protocol_e2e_test import binary_array
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4
from variable_row_corruption_protocol_e2e_test import checksum


def replace_page_bytes(file_image, old, new):
    assert len(old) == len(new) and file_image.count(old) == 1, old
    size = 8192
    offset = file_image.index(old)
    start = offset // size * size
    page = bytearray(file_image[start:start + size])
    assert start > 0 and len(page) == size and offset + len(old) <= start + size
    assert checksum(page) == struct.unpack_from('<H', page, 8)[0]
    page[offset - start:offset - start + len(old)] = new
    struct.pack_into('<H', page, 8, checksum(page))
    return file_image[:start] + page + file_image[start + size:]


def poison_toast(file_image):
    matches = re.findall(rb'__TOAST__[0-9]+', file_image)
    assert len(matches) == 1, matches
    marker = matches[0]
    invalid = marker[:-1] + (b'9' if marker[-1:] != b'9' else b'8')
    return replace_page_bytes(file_image, marker, invalid)


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    home = Path(server['dir']).resolve()
    count = 0

    def sql(query, tag, expected=None, state=None):
        nonlocal count
        packets = client.simple_query(server['sock'], query)
        values, error, message, _, actual, _ = runner.decode_wire_result(packets, include_types=True)
        assert (error, actual, packets[-1]) == (state, tag, (b'Z', b'I')), (query, error, message, packets)
        if expected is not None:
            assert values == expected, (query, values, expected)
        if state:
            assert values == [], (query, values)
        count += 1
        return values

    def stop():
        sql('CHECKPOINT', 'CHECKPOINT')
        server['sock'].close()
        server['process'].terminate()
        assert server['process'].wait(timeout=10) == 0

    def binary(query, expected, types, state=None):
        nonlocal count
        send = client.typed
        server['sock'].sendall(send(b'P', b'\0' + query.encode() + b'\0\0\0') +
                               send(b'B', b'\0\0' + struct.pack('!HHHH', 0, 0, 1, 1)) +
                               send(b'D', b'P\0') + send(b'E', b'\0\0\0\0\0') + send(b'S', b''))
        packets = client.read_until_ready(server['sock'])
        assert [kind for kind, _ in packets[:3]] == [b'1', b'2', b'T'], packets
        assert [(col[3], col[-1]) for col in client.row_description_fields([packets[2]])] == [
            (oid, 1) for oid in types], packets[:3]
        expected_bytes = [struct.pack('!H', len(row)) + b''.join(binary_field(cell) for cell in row) for row in expected]
        assert [body for kind, body in packets if kind == b'D'] == expected_bytes, (query, len(packets))
        assert [kind for kind, _ in packets[3:]] == [b'D'] * len(expected) + [b'E' if state else b'C', b'Z'], packets[-3:]
        if state:
            assert runner.decode_wire_result(packets[-2:])[1] == state, packets[-2:]
        else:
            assert packets[-2] == (b'C', (f'SELECT {len(expected)}\0').encode()), packets[-2:]
        assert packets[-1] == (b'Z', b'I'), packets[-1:]
        count += 1

    def start():
        server['process'] = subprocess.Popen(server['process'].args, cwd=server['dir'],
                                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 20
        while True:
            try:
                runner.reconnect_ours(server, client)
                return
            except ConnectionRefusedError:
                if server['process'].poll() is not None or time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

    try:
        sql('CREATE TYPE demand_item AS (n integer, kept text)', 'CREATE TYPE')
        sql('CREATE TABLE demand_rows (k int PRIMARY KEY, parts demand_item[], ints int[], payload text)', 'CREATE TABLE')
        sql('ALTER TYPE demand_item ADD ATTRIBUTE flag boolean', 'ALTER TYPE')
        sql("INSERT INTO demand_rows VALUES (1, ARRAY[ROW(1,'selected',false)::demand_item,"
            "ROW(2,'unselected-item',true)::demand_item],'{7,NULL,9}',repeat('x',3000))", 'INSERT 0 1')
        query = 'SELECT k,(parts[1]).kept FROM demand_rows ORDER BY k'
        sql(query, 'SELECT 1', [['1', 'selected']])
        sql('SELECT length(payload) FROM demand_rows', 'SELECT 1', [['3000']])
        sql('CREATE TYPE demand_fresh_item AS (n integer, kept text)', 'CREATE TYPE')
        sql('CREATE TABLE demand_fresh(k int PRIMARY KEY, parts demand_fresh_item[], ints int[], payload text)',
            'CREATE TABLE')
        sql("INSERT INTO demand_fresh VALUES (1, ARRAY[ROW(3,'fresh')::demand_fresh_item],"
            "'{1,2,3}',repeat('y',3100))", 'INSERT 0 1')
        stop()
        heap = home / 'info/demand_rows.dt'
        original = heap.read_bytes()
        fresh_heap = home / 'info/demand_fresh.dt'
        fresh = fresh_heap.read_bytes()
        generation = b'(2,unselected-item,t)\x1f1'
        heap.write_bytes(replace_page_bytes(original, generation, generation[:-1] + b'9'))
        start()
        sql('SELECT k,ints[3] FROM demand_rows ORDER BY k', 'SELECT 1', [['1','9']])
        sql('SELECT k,k+2 FROM demand_rows ORDER BY k', 'SELECT 1', [['1','3']])
        sql(query, 'SELECT 1', [['1','selected']])
        sql('SELECT CASE WHEN k=1 THEN ints[3] ELSE (parts[2]).n END FROM demand_rows', 'SELECT 1', [['9']])
        sql('SELECT k,(parts[2]).kept FROM demand_rows ORDER BY k', None, state='XX001')
        sql('SELECT parts FROM demand_rows', None, state='XX001')
        stop()

        heap.write_bytes(poison_toast(original))
        fresh_heap.write_bytes(poison_toast(fresh))
        start()
        sql('SELECT k,ints[3] FROM demand_rows ORDER BY k', 'SELECT 1', [['1','9']])
        sql(query, 'SELECT 1', [['1','selected']])
        sql('SELECT length(payload),ints[3] FROM demand_rows', None, state='58030')
        sql('SELECT k,ints[3] FROM demand_fresh ORDER BY k', 'SELECT 1', [['1','3']])
        sql('SELECT k,(parts[1]).kept FROM demand_fresh ORDER BY k', 'SELECT 1', [['1','fresh']])
        sql('SELECT length(payload),ints[3] FROM demand_fresh', None, state='58030')
        stop()
        heap.write_bytes(original)
        fresh_heap.write_bytes(fresh)
        start()
        sql('SELECT length(payload) FROM demand_rows', 'SELECT 1', [['3000']])

        sql('CREATE ROLE demand_reader', 'CREATE ROLE')
        sql('GRANT SELECT (k,ints) ON demand_rows TO demand_reader', 'GRANT')
        sql('SET ROLE demand_reader', 'SET')
        sql('SELECT k,ints[3] FROM demand_rows ORDER BY k', 'SELECT 1', [['1','9']])
        sql(query, None, state='42501')
        sql('RESET ROLE', 'RESET')
        sql('GRANT SELECT (parts) ON demand_rows TO demand_reader', 'GRANT')
        sql('SET ROLE demand_reader', 'SET')
        sql(query, 'SELECT 1', [['1','selected']])
        sql('RESET ROLE', 'RESET')

        # A sorted prepared row must own the original physical bytes and
        # metadata through spill, not a pointer to the scan's current tuple.
        sql("SET work_mem='64kB'", 'SET')
        sql('SHOW work_mem', 'SHOW', [['64kB']])
        sql('CREATE TABLE demand_sort(k int PRIMARY KEY, grp int, parts demand_item[])', 'CREATE TABLE')
        wanted = []
        for first in range(0, 128, 16):
            inserts = []
            for k in range(first, first + 16):
                grp = (127-k) % 7
                label = f'{k:03d}' + 'p' * 260
                parts = 'NULL' if k % 11 == 0 else f"ARRAY[ROW({k},'{label}',true)::demand_item]"
                inserts.append(f'({k},{grp},{parts})')
                wanted.append((grp, k, None if parts == 'NULL' else label))
            sql('INSERT INTO demand_sort VALUES ' + ','.join(inserts), 'INSERT 0 16')
        statement = ('SELECT k,CASE WHEN clock_timestamp() IS NOT NULL THEN (parts[1]).kept END '
                     'FROM demand_sort ORDER BY grp,k')
        plan = json.loads(sql(f'EXPLAIN (ANALYZE, FORMAT JSON) {statement}', 'EXPLAIN')[0][0])
        assert plan['plan']['children'][0]['nodeType'] == 'TypedSort', plan
        # TypedSort only exposes a spill flag for presorted input in EXPLAIN.
        # Observe the private, unlinked sort file on this actual server.
        def check_spill(operation, *args):
            directory = Path('/proc') / str(server['process'].pid) / 'fd'
            saw_spill = False
            with ThreadPoolExecutor(max_workers=1) as pool:
                completed = pool.submit(operation, *args)
                while not completed.done() and not saw_spill:
                    for fd in directory.iterdir():
                        try:
                            path = str(fd.readlink())
                        except FileNotFoundError:
                            continue
                        if path.startswith(str(home / '.dbms-sort-')) and path.endswith(' (deleted)'):
                            saw_spill = True
                            break
                    if not saw_spill:
                        time.sleep(.002)
                completed.result()
            assert saw_spill, 'sort did not spill under the configured budget'

        check_spill(sql, statement, 'SELECT 128', [[str(k), label] for _, k, label in sorted(wanted)])
        item_oid, array_oid = map(int, sql("SELECT 'demand_item'::regtype::oid,'demand_item[]'::regtype::oid", 'SELECT 1')[0])
        expected = [(int4(k), None if label is None else binary_array(item_oid, [
            binary_record((23, int4(k)), (25, label.encode()), (16, b'\x01'))])) for _, k, label in sorted(wanted)]
        check_spill(binary, 'SELECT k,parts FROM demand_sort ORDER BY grp,k', expected, [23, array_oid])

        fresh_item, fresh_array = map(int, sql("SELECT 'demand_fresh_item'::regtype::oid,"
                                             "'demand_fresh_item[]'::regtype::oid", 'SELECT 1')[0])
        sql("INSERT INTO demand_fresh(k,parts) VALUES (2,ARRAY[ROW(4,'bad-wire')::demand_fresh_item])", 'INSERT 0 1')
        stop()
        safe_fresh = fresh_heap.read_bytes()
        fresh_heap.write_bytes(replace_page_bytes(safe_fresh, b'(4,bad-wire)', b'(4,bad-wire,'))
        start()
        good = binary_record((23, int4(3)), (25, b'fresh'))
        binary('SELECT k,parts FROM demand_fresh ORDER BY k', [(int4(1), binary_array(fresh_item, [good]))],
               [23, fresh_array], state='XX001')
        sql('SELECT k,k+2 FROM demand_fresh ORDER BY k', 'SELECT 2', [['1','3'],['2','4']])
        print(f'{count} checks passed with storage faults, column privileges and a spilled sort.')
    finally:
        runner.stop_ours(server)


if __name__ == '__main__':
    main()
