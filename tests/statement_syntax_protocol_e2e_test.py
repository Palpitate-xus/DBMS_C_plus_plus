#!/usr/bin/env python3
"""Exercise statement-local syntax across errors, catalog changes and restart."""
from uuid import uuid4

from compat.numeric_type_review import Review


def run(test, table):
    query = test.query
    point = f'SELECT /* item */ sku AS "Part" FROM {table} WHERE id=7'
    query(f'CREATE TABLE {table} (id integer PRIMARY KEY, sku text)')
    query(f"INSERT INTO {table} VALUES (7,'old'),(8,'old'),(9,'extra')")
    query(point, [['old']], [25])
    query(f'SELECT sku FROM {table} WHERE id=10', [], [25])
    query(f'SELECT sku FROM {table} ORDER BY sku DESC FETCH FIRST ROW WITH TIES',
          [['old'], ['old']], [25])
    query(f'WITH items AS (SELECT sku FROM {table}) '
          'SELECT sku, count(*) FROM items GROUP BY sku ORDER BY sku',
          [['extra', '1'], ['old', '2']], [25, 20])
    query('BEGIN')
    query('SAVEPOINT before_change')
    query(f"UPDATE {table} SET sku='temporary' WHERE id=7")
    query(point, [['temporary']], [25])
    query(f'SELECT id FROM {table} FETCH FIRST ROW WITH TIES', state='42601')
    query('ROLLBACK TO SAVEPOINT before_change')
    query(point, [['old']], [25])
    query('COMMIT')
    query(f'DROP TABLE {table}')
    query(f'CREATE TABLE {table} (id integer PRIMARY KEY, sku integer)')
    query(f'INSERT INTO {table} VALUES (7,1234)')
    query(point, [['1234']], [23])
    test.parameter(f'SELECT sku FROM {table} WHERE id=$1', ['7'], [23], [['1234']], [23])
    if test.server:
        test.runner.restart_ours_after_crash(test.server, test.client)
        test.sock = test.server['sock']
    query(point, [['1234']], [23])
    test.complete(20)


if __name__ == '__main__':
    review = Review('STATEMENT_SYNTAX')
    name = 'syntax_' + uuid4().hex[:12]
    try:
        run(review, name)
    finally:
        try:
            if not review.server:
                review.client.simple_query(review.sock, 'ROLLBACK')
                review.client.simple_query(review.sock, 'DROP TABLE IF EXISTS ' + name)
        finally:
            review.close()
