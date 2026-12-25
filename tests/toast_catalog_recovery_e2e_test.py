"""Cold recovery, corruption and pre-TOAST catalog migration in a private data directory."""
import subprocess
from pathlib import Path

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        raw = client.simple_query(server['sock'], sql)
        rows, state, error, _, _ = runner.decode_wire_result(raw)
        assert state is None, (sql, state, error)
        return rows

    def identities():
        owner, heap = query("SELECT oid,reltoastrelid FROM pg_class WHERE relname='books'")[0]
        index = query(f"SELECT indexrelid FROM pg_index WHERE indrelid={heap}")[0][0]
        return owner, heap, index

    def without(content, prefix):
        lines = content.splitlines(keepends=True)
        rest = [line for line in lines if not line.startswith(prefix.encode())]
        assert len(rest) == len(lines) - 1, prefix
        return b''.join(rest)

    try:
        query('CREATE TABLE books(id integer, body text)')
        text = 'abcd' * 5000
        query(f"INSERT INTO books VALUES (29,'{text}')")
        owner, heap, index = identities()
        root = Path(server['dir']) / 'info' / 'pg_catalog'
        relations = root / 'pg_class.cat'
        attrs = root / 'pg_attribute.cat'
        edges = root / 'pg_depend.cat'

        def edit_offline():
            originals = {p: p.read_bytes() for p in (relations, attrs, edges)}
            for path, prefix in [(relations, f'{heap},'), (relations, f'{index},'),
                                 (attrs, f'{heap},"chunk_data",'), (attrs, f'{index},"chunk_seq",'),
                                 (edges, f'1259,{heap},'), (edges, f'1259,{index},0,1259,{heap},2,')]:
                damaged = without(originals[path], prefix)
                path.write_bytes(damaged)
                result = subprocess.run(server['process'].args, cwd=server['dir'],
                                        capture_output=True, timeout=runner.wire_timeout())
                assert result.returncode == 1, (path, result.returncode, result.stderr)
                assert b'FATAL:' in result.stderr and b'XX001' in result.stderr, result.stderr
                for p, data in originals.items():
                    assert p.read_bytes() == (damaged if p == path else data), p
                path.write_bytes(originals[path])

            # A legacy catalog has neither the link nor the auxiliary rows.
            ids = (heap.encode(), index.encode())
            lines = []
            for line in originals[relations].splitlines(keepends=True):
                fields = line.split(b',')
                if fields[0] in ids:
                    continue
                if fields[0] == owner.encode():
                    assert fields[17] == ids[0]
                    fields[17] = b'0'
                lines.append(b','.join(fields))
            relations.write_bytes(b''.join(lines))
            for p, pos in [(attrs, 0), (edges, 1)]:
                p.write_bytes(b''.join(line for line in originals[p].splitlines(keepends=True)
                                       if line.split(b',')[pos] not in ids))

        runner.restart_ours_after_crash(server, client, before_restart=edit_offline)
        upgraded = identities()
        assert upgraded[0] == owner and set(upgraded[1:]).isdisjoint({heap, index, '0'})
        assert query('SELECT id,body FROM books') == [['29', text]]
        query('BEGIN')
        query('CREATE TABLE pending(body text)')
        pending = query("SELECT oid,reltoastrelid FROM pg_class WHERE relname='pending'")[0]
        pending_index = query(f"SELECT indexrelid FROM pg_index WHERE indrelid={pending[1]}")[0][0]
        runner.restart_ours_after_crash(server, client)
        assert identities() == upgraded
        assert query(f"SELECT oid FROM pg_class WHERE oid IN ({pending[0]},{pending[1]},{pending_index})") == []
        assert query('SELECT id,body FROM books') == [['29', text]]
        query('CREATE TABLE pending(body text)')
        runner.restart_ours_after_crash(server, client)
        assert identities() == upgraded
        assert query('SELECT id,body FROM books') == [['29', text]]
        print('TOAST_CATALOG_RECOVERY_COMPLETE', owner, upgraded)
    finally:
        runner.stop_ours(server)


if __name__ == '__main__':
    main()
