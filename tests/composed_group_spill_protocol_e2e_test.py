#!/usr/bin/env python3
"""Bound typed group batches without replaying SQL or losing owning values."""
import json
import os
from pathlib import Path
import socket
import sys
from time import monotonic, sleep

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


SOURCE = ' FROM sg_l l JOIN sg_r r ON l.ref=r.id '
TOTALS = ('SELECT l.k,GROUPING(l.k) AS g,count(*) AS n,'
          'sum(l.qty) FILTER (WHERE r.id=1) AS s,count(DISTINCT l.qty) AS d' +
          SOURCE + 'GROUP BY ALL GROUPING SETS((l.k),(l.k),()) ORDER BY g,l.k NULLS LAST')
FIELDS = [('k', 23), ('g', 23), ('n', 20), ('s', 20), ('d', 20)]
COUNT = 240


def totals(data):
    keys = sorted({key for key, _, _ in data if key is not None})
    if any(key is None for key, _, _ in data):
        keys.append(None)

    def summary(rows):
        filtered = [qty for _, ref, qty in rows if ref == 1]
        return len(rows), sum(filtered) if filtered else None, len({qty for _, _, qty in rows})

    return [result for key in keys
            for result in [(key, 0, *summary([row for row in data if row[0] == key]))] * 2] + [
                (None, 1, *summary(data))
            ]


def main():
    reference = '--reference18' in sys.argv
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']
    wire = Wire(client, sock)
    check = Checks(client)

    def plan(sql, count, spill, *, replay=True, ordered=True):
        frames = wire.send_statements('EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) ' + sql)
        rows, state, msg, _, _ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1, (state, msg, sql)
        result = json.loads(rows[0][0])
        if reference:
            assert result[0]['Plan']['Actual Rows'] == count, result
            check.cases += 1
            return None

        def nodes(node):
            yield node
            for child in node.get('children', []):
                yield from nodes(child)

        grouped = [node for node in nodes(result['plan']) if node['nodeType'] == 'TypedGroupAggregate']
        assert len(grouped) == 1, result
        assert grouped[0]['actualRows'] == count, result
        assert grouped[0]['groupMethod'] == ('hash batches' if spill else 'hash memory'), result
        assert (int(grouped[0]['groupSpillBytes']) > 0) == spill, result
        assert (int(grouped[0]['groupSpilledRows']) > 0) == spill, result
        assert (int(grouped[0]['groupBatches']) > 1) == (spill and replay), result
        if spill and ordered:
            assert any(node.get('sortMethod') == 'external merge' for node in nodes(result['plan'])), result
        check.cases += 1
        return grouped[0]

    def live_tapes():
        files = Path('/proc') / str(server['process'].pid) / 'fd'
        if not files.is_dir():
            return None
        opened = []
        for file in files.iterdir():
            try:
                if runner.is_query_scratch_target(server['dir'], (target := os.readlink(file))):
                    opened.append(target)
            except FileNotFoundError:  # An unrelated descriptor closed during enumeration.
                pass
        return opened

    def temporary_files_closed():
        assert not list(Path(server['dir']).glob('.dbms-sort-*')) and not live_tapes()

    def begin_spill(sock):
        # Large enough that it is still grouping when the first tape opens.
        # No ORDER BY, so only the grouping operator can create a tape.
        sql = 'SELECT count(*) FROM sg_l a CROSS JOIN sg_l b GROUP BY a.k,b.k'
        sock.sendall(client.typed(b'Q', sql.encode() + b'\0'))
        deadline = monotonic() + min(15.0,runner.wire_timeout())
        while monotonic() < deadline:
            tapes = live_tapes()
            if tapes and all(name.endswith(' (deleted)') for name in tapes):
                return
            assert server['process'].poll() is None
            sleep(0.01)
        raise AssertionError('grouping never opened an anonymous tape')

    try:
        check.query(wire, 'CREATE TABLE sg_l(k int,ref int,qty int)', 'CREATE TABLE')
        check.query(wire, 'CREATE TABLE sg_r(id int PRIMARY KEY)', 'CREATE TABLE')
        check.query(wire, 'INSERT INTO sg_r VALUES(1),(2)', 'INSERT 0 2')
        data = [(key, ref, (key % 11 + (ref - 1) * 8) - 5)
                for ref in (1, 2) for key in range(COUNT - 1, -1, -1)]
        data += [(None, 1, 0), (None, 1, 0), (3, 9, 72)]
        values = ','.join(f"({'NULL' if key is None else key},{ref},{qty})" for key, ref, qty in data)
        check.query(wire, 'INSERT INTO sg_l VALUES ' + values, f'INSERT 0 {len(data)}')
        visible = [row for row in data if row[1] in (1, 2)]
        expected = totals(visible)

        check.query(wire, "SET work_mem='16MB'", 'SET')
        check.query(wire, TOTALS, f'SELECT {len(expected)}', expected, FIELDS, fmt=1)
        high = plan(TOTALS, len(expected), False)

        check.query(wire, "SET work_mem='64kB'", 'SET')
        for fmt in (None, 0, 1):
            check.query(wire, TOTALS, f'SELECT {len(expected)}', expected, FIELDS, fmt=fmt)
        low = plan(TOTALS, len(expected), True)
        if not reference:
            assert int(low['groupPeakBytes']) < int(high['groupPeakBytes']) // 2, (low, high)
            assert int(low['groupPeakBytes']) < 80 * 1024, low
            temporary_files_closed()
        first_group = 'SELECT count(*) AS n' + SOURCE + 'GROUP BY l.k LIMIT 1'
        check.query(wire, first_group, 'SELECT 1', [(2,)], [('n',20)], fmt=1)
        plan(first_group, 1, True, replay=False, ordered=False)
        if not reference:
            temporary_files_closed()

        # Array equality is not hashable here. Every non-NULL key therefore
        # routes to the same partition, but only equal arrays may combine.
        # Reverse input order and two passes through the keys expose grouping
        # errors and reordering of the aggregate's input within a batch.
        arrays = ('SELECT ARRAY[l.k,l.k+1] AS key,count(l.qty ORDER BY l.qty DESC) AS n' +
                  SOURCE + 'WHERE l.k IS NOT NULL GROUP BY 1 ORDER BY 1')
        array_rows = [('{%s,%s}' % (key, key + 1), 2) for key in range(COUNT)]
        check.query(wire, arrays, f'SELECT {len(array_rows)}', array_rows, [('key',1007),('n',20)], fmt=0)
        collided = plan(arrays, len(array_rows), True)
        if not reference:
            assert int(collided['groupBatches']) > 2 and int(collided['groupPeakBytes']) < 80*1024, collided
            temporary_files_closed()

        # Detect re-evaluation of both volatile FILTER and argument through
        # spill. The full grand total consumes exactly one value per input.
        check.query(wire, 'CREATE SEQUENCE sg_args', 'CREATE SEQUENCE')
        check.query(wire, 'CREATE SEQUENCE sg_filter', 'CREATE SEQUENCE')
        if reference:
            # PG 18.6's low-memory mixed plan on these wide keys can invoke
            # nextval again for deferred groups. Use its sorted plan as the
            # single-evaluation reference, while still forcing spill locally.
            check.query(wire, 'SET enable_hashagg=off', 'SET')
        sequence_groups = 72  # Enough to spill without hundreds of extra durable sequence writes.
        items = sequence_groups * 2
        sequence_sql = ("SELECT GROUPING(l.k) AS g,"
                        "sum(nextval('sg_args')) FILTER (WHERE nextval('sg_filter')>0) AS s" +
                        SOURCE + f"WHERE l.k<{sequence_groups} GROUP BY ROLLUP((l.k, repeat('k',1536)))")
        check.query(wire, 'SELECT s FROM (' + sequence_sql + ') totals WHERE g=1', 'SELECT 1',
                    [(items * (items+1) // 2,)], [('s',1700)])
        for seq in ('sg_args', 'sg_filter'):
            check.query(wire, f"SELECT currval('{seq}') AS n", 'SELECT 1', [(items,)], [('n',20)])
        if not reference:
            plan(sequence_sql, sequence_groups+1, True, ordered=False)
            for seq in ('sg_args','sg_filter'):
                check.query(wire, f"SELECT currval('{seq}') AS n", 'SELECT 1', [(2*items,)], [('n',20)])
        else:
            check.query(wire, 'RESET enable_hashagg', 'RESET')

        # FD-dependent columns must retain their actual typed value across
        # partitions, including SQL NULL and the text 'NULL'.
        check.query(wire, 'CREATE TABLE sg_labels(id int PRIMARY KEY,label text)', 'CREATE TABLE')
        labels = [(key, None if key%7==0 else 'NULL' if key%7==1 else f'label-{key}')
                  for key in range(COUNT)]
        values = ','.join(f"({key}," + ("NULL" if label is None else f"'{label}'") + ")"
                          for key,label in labels)
        check.query(wire, 'INSERT INTO sg_labels VALUES ' + values, f'INSERT 0 {len(labels)}')
        fd = ('SELECT p.id,p.label,count(*) AS n FROM sg_l l JOIN sg_labels p ON p.id=l.k '
              'GROUP BY p.id ORDER BY p.id')
        check.query(wire, fd, f'SELECT {len(labels)}', [(key,label,2+int(key==3)) for key,label in labels],
                    [('id',23),('label',25),('n',20)], fmt=1)

        if not reference:
            can_observe = live_tapes() is not None
            if can_observe:
                with socket.create_connection(('127.0.0.1',server['port']),timeout=runner.wire_timeout()) as connection:
                    pid, secret = client.startup(connection, 'alice', 'info')
                    check.query(Wire(client, connection), "SET work_mem='64kB'", 'SET')
                    begin_spill(connection)
                    client.send_cancel_request(server['port'], pid, secret)
                    messages = client.read_until_ready(connection)
                    assert [client.diagnostic_fields(body)[b'C'] for kind,body in messages if kind==b'E'] == [b'57014']
                    assert messages[-1] == (b'Z',b'I')
                    temporary_files_closed()
                    check.cases += 1
            check.query(wire, 'BEGIN', 'BEGIN', ready=b'T')
            extra = (COUNT+11, 1, 6)
            check.query(wire, f'INSERT INTO sg_l VALUES{extra}', 'INSERT 0 1', ready=b'T')
            before_crash = totals(visible+[extra])
            check.query(wire, TOTALS, f'SELECT {len(before_crash)}', before_crash, FIELDS, ready=b'T')
            if can_observe:
                begin_spill(wire.sock)
            runner.restart_ours_after_crash(server,client)
            wire = Wire(client, server['sock'])
            check.query(wire, "SET work_mem='64kB'", 'SET')
            check.query(wire, TOTALS, f'SELECT {len(expected)}', expected, FIELDS, fmt=1)
            temporary_files_closed()
        print(f'{check.cases} checks passed for bounded grouping batches.')
    finally:
        if reference:
            sock.close()
        else:
            runner.stop_ours(server)


if __name__ == '__main__':
    main()
