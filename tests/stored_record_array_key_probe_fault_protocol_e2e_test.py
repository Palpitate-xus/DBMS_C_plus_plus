#!/usr/bin/env python3
"""Prove an actual index hit and the safe fallbacks on private test data."""
from pathlib import Path
import hashlib
import struct
import subprocess
import time

from checksum_verification_e2e_test import btree_page_checksum
from compat import pg_diff_runner as runner
from stored_array_projection_demand_protocol_e2e_test import replace_page_bytes


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    home = Path(server['dir']).resolve()
    checks = 0

    def sql(statement, tag=None, state=None, rows=None):
        nonlocal checks
        packets = client.simple_query(server['sock'], statement)
        values, actual_state, message, _, actual_tag = runner.decode_wire_result(packets)
        assert (actual_tag, actual_state, packets[-1]) == (tag, state, (b'Z', b'I')), (
            statement, actual_tag, actual_state, message)
        if rows is not None:
            assert values == rows, (statement, values)
        checks += 1

    def stop():
        sql('CHECKPOINT', 'CHECKPOINT')
        server['sock'].close()
        server['process'].terminate()
        assert server['process'].wait(timeout=15) == 0

    def start():
        server['process'] = subprocess.Popen(server['process'].args, cwd=home,
                                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 20
        while True:
            try:
                runner.reconnect_ours(server, client)
                return
            except ConnectionRefusedError:
                assert server['process'].poll() is None and time.monotonic() < deadline
                time.sleep(.05)

    try:
        sql('CREATE TYPE probe_item AS (n numeric, label text)', 'CREATE TYPE')
        sql('CREATE TABLE probe_items(k int PRIMARY KEY, parts probe_item[])', 'CREATE TABLE')
        sql('CREATE UNIQUE INDEX probe_unique ON probe_items(parts)', 'CREATE INDEX')
        sql('''INSERT INTO probe_items VALUES (1,'{"(9.0,probe_bad_tail)"}'),(2,'{"(1.0,hit)"}')''', 'INSERT 0 2')
        hit = '''INSERT INTO probe_items VALUES (3,'{"(1.0,hit)"}')'''
        different_spelling = '''INSERT INTO probe_items VALUES (3,'{"(1.00,hit)"}')'''
        lookup = '''SELECT k FROM probe_items WHERE parts='{"(1.00,hit)"}' '''
        no_match = '''SELECT k FROM probe_items WHERE parts='{"(7.0,new)"}' '''
        batch_lookup = '''SELECT k FROM probe_items WHERE parts IN ('{"(1.00,hit)"}','{"(7.0,new)"}',NULL)'''
        one, both = [['2']], [['1'], ['2']]
        stop()
        [table] = home.rglob('probe_items.dt')
        [index] = home.rglob('probe_items_parts.idx')
        index_format = struct.unpack_from('=H', index.read_bytes(), 10)[0]
        typed = index_format == 0xc557
        if typed:
            offline = subprocess.run([runner.DBMS_MAIN, '-D', home, '--verify-data-checksums'],
                                     text=True, capture_output=True, timeout=25)
            assert offline.returncode == 0 and 'B+ tree index scan completed' in offline.stdout, offline
        original = table.read_bytes()
        # Valid heap page, deliberately invalid record syntax in a row that
        # precedes the true hit in a full scan.
        table.write_bytes(replace_page_bytes(original, b'(9.0,probe_bad_tail)', b'[9.0,probe_bad_tail)'))
        start()
        sql(hit, state='23505')
        sql(different_spelling, state='23505' if typed else 'XX001')
        if typed:
            sql(lookup, 'SELECT 1', rows=one)
            sql(no_match, 'SELECT 0', rows=[])
            sql(lookup + 'FOR UPDATE', 'SELECT 1', rows=one)
            sql(no_match + 'FOR SHARE', 'SELECT 0', rows=[])
            sql(batch_lookup, 'SELECT 1', rows=one)
            sql("""DELETE FROM probe_items WHERE parts IN ('{"(44.0,missing)"}', NULL)""", 'DELETE 0')
            # A fresh key has no position in either bucket. A current,
            # quiescent probe must not scan an unrelated damaged record.
            sql("""INSERT INTO probe_items VALUES (3,'{"(7.0,new)"}')""", 'INSERT 0 1')
            sql('SELECT k FROM probe_items WHERE k=3', 'SELECT 1', rows=[['3']])
            sql('DELETE FROM probe_items WHERE k=3', 'DELETE 1')
        sql('SELECT k FROM probe_items WHERE k=2', 'SELECT 1', rows=one)
        stop()
        table.write_bytes(original)

        # Point a valid leaf entry at the wrong live tuple. Rechecking its
        # full value rejects the pointer without treating it as absence.
        pages = bytearray(index.read_bytes())
        root, _, _, fmt = struct.unpack_from('=IIHH', pages)
        assert fmt == index_format and fmt in (0xc552, 0xc557) and root > 0
        offset = root * 4096
        page = bytearray(pages[offset:offset + 4096])
        assert page[0] == 1 and struct.unpack_from('=H', page, 1)[0] == 2
        keys = [bytes(page[3:23]), bytes(page[23:43])]
        if typed:
            assert pages[12:16] == struct.pack('=HBB', 2, 2, 4)

            def fingerprint(n, label):
                stream = struct.pack('<III', 1, 1, 1) + b'\1'
                for token in (n, label):
                    stream += b'\1' + struct.pack('<I', len(token)) + token
                return b'\1' + hashlib.sha256(stream).digest()[:19]

            slot = keys.index(fingerprint(b'1', b'hit'))
            assert keys[1-slot] == fingerprint(b'9', b'probe_bad_tail')
        else:
            assert b'1.0' in keys[0] and b'9.0' in keys[1], keys
            slot = 0
        locations = struct.unpack_from('=qq', page, 43)
        assert locations[0] != locations[1]
        struct.pack_into('=q', page, 43 + slot * 8, locations[1-slot])
        struct.pack_into('=I', page, 4092, btree_page_checksum(page, root))
        pages[offset:offset + 4096] = page
        index.write_bytes(pages)
        start()
        sql(hit, state='23505')
        sql(different_spelling, state='23505')
        sql(hit + ' ON CONFLICT(parts) DO NOTHING', 'INSERT 0 0')
        sql(lookup, 'SELECT 1', rows=one)
        if typed:
            sql(lookup + 'FOR UPDATE', 'SELECT 1', rows=one)
            sql(batch_lookup, 'SELECT 1', rows=one)
            # Fallback must reach the actual match and reject the assignment,
            # rather than silently reporting a successful zero-row UPDATE.
            sql("""UPDATE probe_items SET k=NULL WHERE parts IN ('{"(1.000,hit)"}', NULL)""", state='23502')
        sql('SELECT k FROM probe_items ORDER BY k', 'SELECT 2', rows=both)
        sql('REINDEX INDEX probe_unique', 'REINDEX')
        sql(hit, state='23505')
        print(f'{checks} checks passed for index verification and fallback with private faults.')
    finally:
        runner.stop_ours(server)


if __name__ == '__main__':
    main()
