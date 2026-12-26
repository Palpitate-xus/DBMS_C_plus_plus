#!/usr/bin/env python3
"""Ordinary wide tables, nullable row boundaries and the 1600-column limit.

Project mode owns its private data directory and performs a normal restart.
The optional --reference18 mode requires an explicitly identified private
PostgreSQL 18.6 endpoint. The 1600-column int4 rows fit in one 8 KiB page;
this test does not claim arbitrary oversized rows fit in that page.
"""
from compat.regtype_projection_protocol import run


def steps(prefix):
    legacy, thirty_one, sixty_five, alter64, max_table, retry, duplicate = (
        prefix + suffix for suffix in ('_legacy', '_31', '_65', '_alter64', '_1600', '_retry', '_duplicate'))
    index = prefix + '_late_idx'
    fk_parent, fk_child = prefix + '_fk_parent', prefix + '_fk_child'
    commands = []

    def add(label, sql, rows=None, oids=None, headers=None, state=None,
            setup=False, kind=None):
        item = dict(label=label, sql=sql, rows=rows, oids=oids, state=state,
                    ready='I', setup=setup, headers=headers, unordered=False, capture=None)
        if kind:
            item['statement_kind'] = kind
        commands.append(item)

    def column(n):
        return 'c%04d' % n

    def declaration(n):
        return ','.join(column(i) + ' integer' for i in range(1, n + 1))

    # Existing narrow schema and its rows survive subsequent ALTERs/restart.
    add('legacy-create', 'CREATE TABLE ' + legacy + '(' + declaration(29) + ')', setup=True)
    add('legacy-insert', 'INSERT INTO ' + legacy + '(c0001,c0029) VALUES (1,29)', setup=True)
    add('legacy-add-30', 'ALTER TABLE ' + legacy + ' ADD COLUMN c0030 integer', setup=True, kind='ALTER TABLE')
    add('legacy-old-null', 'SELECT c0001,c0029,c0030 FROM ' + legacy,
        [['1','29',None]], [23,23,23], ['c0001','c0029','c0030'])

    add('create-31', 'CREATE TABLE ' + thirty_one + '(' + declaration(31) + ')', setup=True)
    add('insert-31', 'INSERT INTO ' + thirty_one + '(c0001,c0030,c0031) VALUES (1,NULL,31)', setup=True)
    add('select-31', 'SELECT c0001,c0030,c0031 FROM ' + thirty_one,
        [['1',None,'31']], [23,23,23], ['c0001','c0030','c0031'])

    add('create-65', 'CREATE TABLE ' + sixty_five + '(' + declaration(65) + ')', setup=True)
    row_a = [None if i % 2 == 0 else str(i) for i in range(1,66)]
    row_b = [str(i) if i % 2 == 0 else None for i in range(1,66)]
    row_a[0], row_b[0] = '1', '2'
    literals = lambda row: ','.join('NULL' if value is None else value for value in row)
    add('insert-65-a', 'INSERT INTO ' + sixty_five + ' VALUES (' + literals(row_a) + ')', setup=True)
    add('insert-65-b', 'INSERT INTO ' + sixty_five + ' VALUES (' + literals(row_b) + ')', setup=True)
    add('star-65', 'SELECT * FROM ' + sixty_five + ' ORDER BY c0001', [row_a,row_b], [23]*65,
        [column(i) for i in range(1,66)])
    add('bitmap-65', 'SELECT c0001,c0063,c0064,c0065 FROM ' + sixty_five + ' ORDER BY c0001',
        [['1','63',None,'65'], ['2',None,'64',None]], [23]*4,
        ['c0001','c0063','c0064','c0065'])
    add('row-65', 'SELECT ROW(c0063,c0064,c0065) FROM ' + sixty_five + ' ORDER BY c0001',
        [['(63,,65)'], ['(,64,)']], [2249], ['row'])
    add('index-65', 'CREATE INDEX ' + index + ' ON ' + sixty_five + '(c0065)', setup=True)
    add('index-select-65', 'SELECT c0001,c0065 FROM ' + sixty_five + ' WHERE c0065=65',
        [['1','65']], [23,23], ['c0001','c0065'])

    # Add a nullable 65th attribute to an existing physical 64-column row.
    add('alter-create-64', 'CREATE TABLE ' + alter64 + '(' + declaration(64) + ')', setup=True)
    add('alter-insert-old', 'INSERT INTO ' + alter64 + '(c0001,c0063,c0064) VALUES (1,63,64)', setup=True)
    add('alter-add-65', 'ALTER TABLE ' + alter64 + ' ADD COLUMN c0065 integer', setup=True, kind='ALTER TABLE')
    add('alter-old-null', 'SELECT c0001,c0063,c0064,c0065 FROM ' + alter64,
        [['1','63','64',None]], [23]*4, ['c0001','c0063','c0064','c0065'])
    add('alter-update-65', 'UPDATE ' + alter64 + ' SET c0065=65 WHERE c0001=1', setup=True)
    add('alter-updated', 'SELECT c0001,c0063,c0064,c0065 FROM ' + alter64,
        [['1','63','64','65']], [23]*4, ['c0001','c0063','c0064','c0065'])
    add('duplicate-add', 'ALTER TABLE ' + alter64 + ' ADD COLUMN c0065 integer', state='42701', kind='ALTER TABLE')
    add('missing-late-column', 'SELECT c0066 FROM ' + alter64, state='42703')

    add('create-1600', 'CREATE TABLE ' + max_table + '(' + declaration(1600) + ')', setup=True)
    alternating = [None if i % 2 == 0 else str(i) for i in range(1,1601)]
    full = [str(i) for i in range(1,1601)]
    alternating[0], full[0] = '1', '2'
    add('insert-1600-null', 'INSERT INTO ' + max_table + ' VALUES (' + literals(alternating) + ')', setup=True)
    add('insert-1600-full', 'INSERT INTO ' + max_table + ' VALUES (' + literals(full) + ')', setup=True)
    add('star-1600', 'SELECT * FROM ' + max_table + ' ORDER BY c0001', [alternating,full], [23]*1600,
        [column(i) for i in range(1,1601)])
    add('boundary-1600', 'SELECT c0001,c0063,c0064,c0065,c1599,c1600 FROM ' + max_table + ' ORDER BY c0001',
        [['1','63',None,'65','1599',None], ['2','63','64','65','1599','1600']], [23]*6,
        ['c0001','c0063','c0064','c0065','c1599','c1600'])
    add('row-1600', 'SELECT ROW(c0063,c0064,c0065) FROM ' + max_table + ' ORDER BY c0001',
        [['(63,,65)'], ['(63,64,65)']], [2249], ['row'])
    add('too-many', 'CREATE TABLE ' + retry + '(' + declaration(1601) + ')', state='54011')
    add('reuse-after-reject', 'CREATE TABLE ' + retry + '(id integer)', setup=True)
    add('reuse-insert', 'INSERT INTO ' + retry + ' VALUES (7)', setup=True)
    add('reuse-select', 'SELECT id FROM ' + retry, [['7']], [23], ['id'])
    add('duplicate-definition', 'CREATE TABLE ' + duplicate + '(a integer,a integer)', state='42701')
    # A single column can participate in more than 30 distinct constraints.
    # Check every catalog row and make only the last FK fail during DML.
    add('fk-parent', f'CREATE TABLE {fk_parent}(id integer PRIMARY KEY)', setup=True)
    add('fk-seed', f'INSERT INTO {fk_parent} VALUES (7)', setup=True)
    constraints = ','.join(f'CONSTRAINT fk{i:02} FOREIGN KEY (x) REFERENCES {fk_parent}(id)'
                           for i in range(31))
    add('fk-invalid-last', f'CREATE TABLE {fk_child}(x int, {constraints}, '
        f'FOREIGN KEY (x) REFERENCES {fk_parent}(absent))', state='42703')
    add('fk-not-published', f'SELECT * FROM {fk_child}', state='42P01')
    add('fk-create-31', f'CREATE TABLE {fk_child}(x int,y int,{constraints})', setup=True)
    add('fk-add-32', f'ALTER TABLE {fk_child} ADD CONSTRAINT fk31 FOREIGN KEY (y) '
        f'REFERENCES {fk_parent}(id) DEFERRABLE INITIALLY DEFERRED', kind='ALTER TABLE')
    catalog_sql = ("SELECT conname,conkey,confkey,condeferrable,condeferred FROM pg_constraint "
                   f"WHERE conrelid='{fk_child}'::regclass::oid ORDER BY conname")
    expected = [[f'fk{i:02}', '{1}', '{1}', 'f', 'f'] for i in range(31)]
    expected.append(['fk31', '{2}', '{1}', 't', 't'])
    add('fk-32-catalog', catalog_sql, expected, [19,1005,1005,16,16])
    add('fk-invalid-y', f'INSERT INTO {fk_child} VALUES (7,8)', state='23503')
    add('fk-valid', f'INSERT INTO {fk_child} VALUES (7,7)', setup=True)
    add('fk-parent-blocked', f'DELETE FROM {fk_parent}', state='23503')

    # Key width is a separate limit. Check the last position, both when
    # comparing rows and when reading the stored catalog after restart.
    wide_parent, wide_child = prefix + '_wide_parent', prefix + '_wide_child'
    keys = ','.join(column(i) for i in range(1,33))
    values = ','.join(str(i) for i in range(1,33))
    add('key-33', f'CREATE TABLE {wide_parent}({declaration(33)},PRIMARY KEY({keys},c0033))',
        state='54011')
    add('key-32', f'CREATE TABLE {wide_parent}({declaration(32)},PRIMARY KEY({keys}))', setup=True)
    add('key-seed', f'INSERT INTO {wide_parent} VALUES({values})', setup=True)
    add('key-child', f'CREATE TABLE {wide_child}({declaration(32)},CONSTRAINT fk_wide '
        f'FOREIGN KEY ({keys}) REFERENCES {wide_parent}({keys}) MATCH FULL)', setup=True)
    add('key-too-wide', f'ALTER TABLE {wide_child} ADD CONSTRAINT too_wide FOREIGN KEY '
        f'({keys},c0001) REFERENCES {wide_parent}({keys},c0001)', state='54011')
    add('key-match', f'INSERT INTO {wide_child} VALUES({values})', setup=True)
    add('key-last-null', f'UPDATE {wide_child} SET c0032=NULL', state='23503')
    add('key-last-wrong', f'UPDATE {wide_child} SET c0032=42', state='23503')

    # CREATE, ALTER and the on-disk reader must agree on both limits.
    many, alt = prefix + '_many_unique', prefix + '_alter_key'
    unique = ','.join(f'CONSTRAINT {prefix}_uk{i} UNIQUE ({column(i)})' for i in range(1,32))
    add('unique-create', f'CREATE TABLE {many}({declaration(32)},{unique})', setup=True)
    add('unique-seed', f'INSERT INTO {many}(c0031,c0032) VALUES(31,32)', setup=True)
    add('unique-last', f'INSERT INTO {many}(c0031) VALUES(31)', state='23505')
    add('unique-add', f'ALTER TABLE {many} ADD CONSTRAINT {prefix}_uk32 UNIQUE (c0032)',
        kind='ALTER TABLE')
    add('unique-added', f'INSERT INTO {many}(c0032) VALUES(32)', state='23505')
    # Failed CREATE must leave the same table name available. Failed ALTER
    # must preserve the old row and leave no partial key in pg_constraint.
    for label, kind in [('pk', 'PRIMARY KEY'), ('uk', 'UNIQUE')]:
        for case, last, error in [('repeat', 'a', '42701'), ('missing', 'absent', '42703')]:
            add(f'create-{label}-{case}', f'CREATE TABLE {alt}(a int,b int,{kind}(a,b,{last}))',
                state=error)
    add('invalid-keys-not-published', f'SELECT * FROM {alt}', state='42P01')
    add('alter-key-create', f'CREATE TABLE {alt}({declaration(33)})', setup=True)
    add('alter-key-seed', f'INSERT INTO {alt} VALUES({values},33)', setup=True)
    for label, kind in [('pk','PRIMARY KEY'), ('uk','UNIQUE')]:
        for case, last, error in [('repeat', 'c0001', '42701'), ('missing', 'absent', '42703')]:
            add(f'alter-{label}-{case}', f'ALTER TABLE {alt} ADD CONSTRAINT {prefix}_{label} '
                f'{kind}(c0001,c0032,{last})', state=error)
        add('alter-too-wide-' + label, f'ALTER TABLE {alt} ADD CONSTRAINT {prefix}_{label} '
            f'{kind}({keys},c0033)', state='54011')
    add('no-partial-key', "SELECT conname FROM pg_constraint "
        f"WHERE conrelid='{alt}'::regclass::oid AND contype IN ('p','u')", [], [19])
    add('alter-key-add', f'ALTER TABLE {alt} ADD CONSTRAINT {prefix}_pk PRIMARY KEY({keys})',
        kind='ALTER TABLE')
    add('alter-key-duplicate', f'INSERT INTO {alt} VALUES({values},34)', state='23505')
    commands.append({'restart': True})
    add('cold-unique-last', f'INSERT INTO {many}(c0031) VALUES(31)', state='23505')
    add('cold-unique-added', f'INSERT INTO {many}(c0032) VALUES(32)', state='23505')
    add('cold-unique-count', f'SELECT c0031,c0032 FROM {many}', [['31','32']], [23,23])
    add('cold-alter-key-row', f'SELECT c0032,c0033 FROM {alt}', [['32','33']], [23,23])
    add('cold-alter-key-duplicate', f'INSERT INTO {alt} VALUES({values},35)', state='23505')
    add('cold-fk-32', catalog_sql, expected, [19,1005,1005,16,16])
    add('cold-fk-invalid-y', f'UPDATE {fk_child} SET y=8', state='23503')
    add('cold-fk-row', f'SELECT x,y FROM {fk_child}', [['7','7']], [23,23])
    add('cold-fk-drop', f'ALTER TABLE {fk_child} DROP CONSTRAINT fk31', kind='ALTER TABLE')
    add('cold-fk-update', f'UPDATE {fk_child} SET y=8')
    add('cold-fk-31', catalog_sql, expected[:-1], [19,1005,1005,16,16])
    add('cold-wide-key', "SELECT conkey,confkey,conpfeqop[32] FROM pg_constraint "
        f"WHERE conrelid='{wide_child}'::regclass::oid",
        [['{' + values + '}', '{' + values + '}', '96']], [1005,1005,26])
    add('cold-wide-delete', f'DELETE FROM {wide_parent}', state='23503')
    add('cold-wide-row', f'SELECT c0001,c0032 FROM {wide_child}', [['1','32']], [23,23])
    add('cold-legacy', 'SELECT c0001,c0029,c0030 FROM ' + legacy,
        [['1','29',None]], [23,23,23], ['c0001','c0029','c0030'])
    add('cold-31', 'SELECT c0001,c0030,c0031 FROM ' + thirty_one,
        [['1',None,'31']], [23,23,23], ['c0001','c0030','c0031'])
    add('cold-65', 'SELECT c0001,c0063,c0064,c0065 FROM ' + sixty_five + ' ORDER BY c0001',
        [['1','63',None,'65'], ['2',None,'64',None]], [23]*4, ['c0001','c0063','c0064','c0065'])
    add('cold-index-65', 'SELECT c0001,c0065 FROM ' + sixty_five + ' WHERE c0065=65',
        [['1','65']], [23,23], ['c0001','c0065'])
    add('cold-alter-65', 'SELECT c0001,c0063,c0064,c0065 FROM ' + alter64,
        [['1','63','64','65']], [23]*4, ['c0001','c0063','c0064','c0065'])
    add('cold-1600', 'SELECT c0001,c0063,c0064,c0065,c1599,c1600 FROM ' + max_table + ' ORDER BY c0001',
        [['1','63',None,'65','1599',None], ['2','63','64','65','1599','1600']], [23]*6,
        ['c0001','c0063','c0064','c0065','c1599','c1600'])
    add('cold-reuse', 'SELECT id FROM ' + retry, [['7']], [23], ['id'])
    return commands, [legacy, thirty_one, sixty_five, alter64, max_table, retry, duplicate, fk_parent, fk_child,
                      wide_parent, wide_child, many, alt], []


def main():
    run(steps, entry_file=__file__, cohort='wide_table',
        expected_checks=94)


if __name__ == '__main__':
    main()
