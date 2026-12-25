"""Check catalog visibility across DDL, rollback, reconnect and crash recovery."""
import socket

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def check_columns(wire, table, name, oid, value, ready=b'I'):
    sql = f'SELECT * FROM {table}'
    messages = wire.send_statements(sql)
    wire.check(sql, messages, fields=[(name, oid)], rows=[[value]], ready=ready)
    fields = wire.client.row_description_fields(messages)
    relation = fields[0][1]
    assert relation and fields[0][2] == 1, fields
    wire.query(f'SELECT attname,atttypid FROM pg_catalog.pg_attribute '
               f'WHERE attrelid={relation} AND attnum=1', rows=[[name, str(oid)]], ready=ready)
    wire.query(f"SELECT oid FROM pg_catalog.pg_class WHERE relname='{table}'",
               rows=[[str(relation)]], ready=ready)
    return relation


def exercise(writer, reader, table):
    writer.command(f'CREATE TABLE {table}(original integer)', 'CREATE TABLE')
    writer.command(f'INSERT INTO {table} VALUES (42)', 'INSERT 0 1')
    original = check_columns(reader, table, 'original', 23, '42')
    writer.command('BEGIN', 'BEGIN', b'T')
    writer.command(f'ALTER TABLE {table} RENAME COLUMN original TO draft', 'ALTER TABLE', b'T')
    assert check_columns(writer, table, 'draft', 23, '42', b'T') == original
    writer.command('ROLLBACK', 'ROLLBACK')
    for session in (writer, reader):
        assert check_columns(session, table, 'original', 23, '42') == original
    writer.command('BEGIN', 'BEGIN', b'T')
    writer.command(f'ALTER TABLE {table} RENAME COLUMN original TO final_name', 'ALTER TABLE', b'T')
    writer.command('COMMIT', 'COMMIT')
    assert check_columns(reader, table, 'final_name', 23, '42') == original
    reader.query(f'SELECT original FROM {table}', state='42703', tag=None)
    writer.command(f'DROP TABLE {table}', 'DROP TABLE')
    writer.command(f'CREATE TABLE {table}(label text)', 'CREATE TABLE')
    writer.command(f"INSERT INTO {table} VALUES ('current')", 'INSERT 0 1')
    replacement = check_columns(reader, table, 'label', 25, 'current')
    assert replacement != original
    return replacement


def main():
    review = Review('catalog_declaration_snapshot')
    try:
        runner, client = review.runner, review.client
        with socket.create_connection(review.sock.getpeername(), timeout=runner.wire_timeout()) as peer:
            if review.server:
                client.startup(peer, 'alice', 'info')
            else:
                _, _, user, database, password = runner._reference_connection_settings()
                client.startup_reference(peer, user, database, password)
            for extended in (False, True):
                writer = Wire(client, review.sock, extended)
                reader = Wire(client, peer, extended)
                table = 'catalog_visibility_' + str(int(extended))
                replacement = exercise(writer, reader, table)
                print('PASS', table)
        if review.server:
            writer.command('BEGIN', 'BEGIN', b'T')
            writer.command(f'ALTER TABLE {table} RENAME COLUMN label TO transient', 'ALTER TABLE', b'T')
            assert check_columns(writer, table, 'transient', 25, 'current', b'T') == replacement
            runner.restart_ours_after_crash(review.server, client)
            review.sock = review.server['sock']
            assert check_columns(Wire(client, review.sock), table, 'label', 25, 'current') == replacement
            print('PASS crash recovery')
    finally:
        review.close()


if __name__ == '__main__':
    main()
