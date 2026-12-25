"""Offline catalog edits only touch a fresh, test-owned local server."""
import subprocess
from pathlib import Path

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        messages = client.simple_query(server['sock'], sql)
        rows, state, error, _, _ = runner.decode_wire_result(messages)
        assert state is None, (sql, state, error)
        return rows

    def identities():
        return query("SELECT 'books'::regclass::oid, 'books'::regtype::oid, 'books[]'::regtype::oid")[0]

    def remove_line(content, prefix):
        lines = content.splitlines(keepends=True)
        remaining = [line for line in lines if not line.startswith(prefix)]
        assert len(remaining) == len(lines) - 1, prefix
        return b''.join(remaining)

    try:
        query('CREATE TABLE books(id integer)')
        query('INSERT INTO books VALUES(29)')
        rel, row, array = identities()
        root = Path(server['dir']) / 'info' / 'pg_catalog'
        types = root / 'pg_type.cat'
        dependencies = root / 'pg_depend.cat'
        relations = root / 'pg_class.cat'

        def edit_offline():
            original = {path: path.read_bytes() for path in (types, dependencies, relations)}
            legacy = original.copy()
            for path, prefix in ((types, ''), (dependencies, '1247,')):
                for oid in (row, array):
                    start = f'{prefix}{oid},'.encode()
                    damaged = remove_line(original[path], start)
                    path.write_bytes(damaged)
                    result = subprocess.run(server['process'].args, cwd=server['dir'],
                                            capture_output=True, timeout=runner.wire_timeout())
                    assert result.returncode == 1, (path, result.returncode, result.stderr)
                    assert b'FATAL:' in result.stderr and b'XX001' in result.stderr, result.stderr
                    for file, data in original.items():
                        assert file.read_bytes() == (damaged if file == path else data), file
                    path.write_bytes(original[path])
                    legacy[path] = remove_line(legacy[path], start)

            # Prior catalogs have no type link, no owned types and no
            # corresponding internal dependencies. Leave the table intact.
            start = f'{rel},"books",2200,'.encode()
            link = start + row.encode() + b','
            assert legacy[relations].count(link) == 1
            legacy[relations] = legacy[relations].replace(link, start + b'0,')
            for path, data in legacy.items():
                path.write_bytes(data)

        runner.restart_ours_after_crash(server, client, edit_offline)
        upgraded = identities()
        assert upgraded[0] == rel and int(upgraded[1]) > int(upgraded[2]) > int(row), upgraded
        assert query('SELECT id FROM books') == [['29']]
        runner.restart_ours_after_crash(server, client)
        assert identities() == upgraded
        assert query('SELECT id FROM books') == [['29']]
        print('TABLE_ROW_TYPE_RECOVERY_COMPLETE', rel, upgraded)
    finally:
        runner.stop_ours(server)


if __name__ == '__main__':
    main()
