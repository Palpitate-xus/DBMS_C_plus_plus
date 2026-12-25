"""Check owned TOAST catalog objects against PostgreSQL 18 with --reference18."""
import random
import string

from compat.numeric_type_review import Review


def main():
    t = Review('toast_catalog')

    def q(sql, state=None):
        raw = t.client.simple_query(t.sock, sql)
        rows, actual, message, _, _ = t.runner.decode_wire_result(raw)
        assert actual == state, (sql, actual, message)
        return rows

    def check(table, needed, previous=None):
        owner, heap, role, persistence = q(
            f"SELECT oid,reltoastrelid,relowner,relpersistence FROM pg_class WHERE oid='{table}'::regclass::oid")[0]
        if not needed:
            assert heap == '0', (table, heap)
            return owner
        name = 'pg_toast_' + owner
        assert heap != '0', table
        index = q(f"SELECT oid FROM pg_class WHERE relnamespace=99 AND relname='{name}_index'")[0][0]
        assert q(f"SELECT oid,relname,relkind,relam,reltype,relowner,relpersistence,relhasindex,relnatts,relreplident "
                 f"FROM pg_class WHERE relnamespace=99 AND oid IN ({heap},{index}) ORDER BY oid") == [
                     [heap, name, 't', '2', '0', role, persistence, 't', '3', 'n'],
                     [index, name+'_index', 'i', '403', '0', role, persistence, 'f', '2', 'n']]
        assert q(f"SELECT 'pg_toast.{name}'::regclass::oid,'pg_toast.{name}_index'::regclass::oid") == [[heap, index]]
        assert q(f"SELECT attrelid,attnum,attname,atttypid,attlen,attbyval,attstorage,attnotnull "
                 f"FROM pg_attribute WHERE attrelid IN ({heap},{index}) AND attnum>0 ORDER BY attrelid,attnum") == [
                     [heap, '1', 'chunk_id', '26', '4', 't', 'p', 'f'],
                     [heap, '2', 'chunk_seq', '23', '4', 't', 'p', 'f'],
                     [heap, '3', 'chunk_data', '17', '-1', 'f', 'p', 'f'],
                     [index, '1', 'chunk_id', '26', '4', 't', 'p', 'f'],
                     [index, '2', 'chunk_seq', '23', '4', 't', 'p', 'f']]
        assert q(f"SELECT count(*) FROM pg_attribute WHERE attrelid={heap} AND attnum<0") == [['6']]
        assert q(f"SELECT objid,refclassid,refobjid,refobjsubid,deptype FROM pg_depend "
                 f"WHERE classid=1259 AND objid IN ({heap},{index}) ORDER BY objid,refobjsubid") == [
                     [heap, '1259', owner, '0', 'i'], [index, '1259', heap, '1', 'a'], [index, '1259', heap, '2', 'a']]
        assert q(f"SELECT indexrelid,indrelid,indnatts,indnkeyatts,indisunique,indisprimary,indisvalid,indisready "
                 f"FROM pg_index WHERE indrelid={heap}") == [[index, heap, '2', '2', 't', 't', 't', 't']]
        assert q(f"SELECT pg_get_indexdef({index})") == [
            [f'CREATE UNIQUE INDEX {name}_index ON pg_toast.{name} USING btree (chunk_id, chunk_seq)']]
        ids = owner, heap, index
        if previous:
            assert ids == previous, (ids, previous)
        return ids

    def gone(ids):
        owner, heap, index = ids
        for catalog, column in [('pg_class', 'oid'), ('pg_attribute', 'attrelid'), ('pg_index', 'indexrelid')]:
            assert q(f"SELECT {column} FROM {catalog} WHERE {column} IN ({owner},{heap},{index})") == []
        assert q(f"SELECT objid FROM pg_depend WHERE classid=1259 AND objid IN ({heap},{index})") == []

    try:
        q('CREATE TABLE wide_table(id integer, value_text text)')
        ids = check('wide_table', True)
        payload = ''.join(random.Random(751).choices(string.ascii_letters + string.digits, k=32000))
        q(f"INSERT INTO wide_table VALUES (9,'{payload}')")
        q('BEGIN')
        q('ALTER TABLE wide_table SET UNLOGGED')
        transient = check('wide_table', True)
        assert transient[0] == ids[0] and set(transient[1:]).isdisjoint(ids[1:])
        assert q('SELECT value_text FROM wide_table') == [[payload]]
        q('ROLLBACK')
        check('wide_table', True, ids)
        assert q(f"SELECT oid FROM pg_class WHERE oid IN ({transient[1]},{transient[2]})") == []
        for mode in ('UNLOGGED', 'LOGGED'):
            old = ids
            old_node = q(f"SELECT relfilenode FROM pg_class WHERE oid={ids[0]}")
            q('ALTER TABLE wide_table SET ' + mode)
            ids = check('wide_table', True)
            assert q('SELECT value_text FROM wide_table') == [[payload]]
            expected_mode = 'u' if mode == 'UNLOGGED' else 'p'
            assert q(f"SELECT relpersistence FROM pg_class WHERE oid={ids[0]}") == [[expected_mode]]
            assert ids[0] == old[0] and set(ids[1:]).isdisjoint(old[1:])
            assert q(f"SELECT relfilenode FROM pg_class WHERE oid={ids[0]}") != old_node
            assert q(f"SELECT oid FROM pg_class WHERE oid IN ({old[1]},{old[2]})") == []
            q('ALTER TABLE wide_table SET ' + mode)
            check('wide_table', True, ids)
        q('ALTER TABLE wide_table RENAME TO renamed')
        q('CREATE SCHEMA dest')
        q('ALTER TABLE renamed SET SCHEMA dest')
        check('dest.renamed', True, ids)
        q('BEGIN')
        q('DROP TABLE dest.renamed')
        gone(ids)
        q('ROLLBACK')
        if t.server:
            t.runner.restart_ours_after_crash(t.server, t.client)
            t.sock = t.server['sock']
        check('dest.renamed', True, ids)
        assert q('SELECT value_text FROM dest.renamed') == [[payload]]
        q('DROP TABLE dest.renamed')
        gone(ids)
        q('DROP SCHEMA dest')
        q('CREATE TABLE small_table(i integer)')
        owner = check('small_table', False)
        q('ALTER TABLE small_table ADD COLUMN v text')
        ids = check('small_table', True)
        assert ids[0] == owner
        q('ALTER TABLE small_table DROP COLUMN v')
        check('small_table', True, ids)
        q('DROP TABLE small_table')
        gone(ids)
        for decl, needed in [('v varchar(501)', False), ('v varchar(502)', True),
                             ('i integer,v varchar(500)', False), ('i bigint,v varchar(500)', True),
                             ('s varchar(300),v varchar(200)', False), ('s varchar(300),v varchar(201)', True),
                             ('v text[]', True), ('v bytea', True), ('v numeric(9,3)', False),
                             ('v numeric', True), ('v bit(8)', False), ('v varbit(8)', False), ('v jsonb', True)]:
            q(f'CREATE TABLE sized({decl})')
            result = check('sized', needed)
            q('DROP TABLE sized')
            if needed:
                gone(result)
        print('TOAST_CATALOG_COMPLETE')
    finally:
        t.close()


if __name__ == '__main__':
    main()
