"""Read the persisted sequence reservation as a typed, read-only relation."""
import struct
import uuid

from compat.numeric_type_review import Review


def check_binary(test):
    sql = b"SELECT x.is_called AS used,x.last_value AS high FROM sr_read x"
    c = test.client
    pack = struct.pack
    parse = b'\0' + sql + b'\0' + pack('!H', 0)
    bind = b'\0\0' + pack('!HHHH', 0, 0, 1, 1)
    test.sock.sendall(c.typed(b'P', parse) + c.typed(b'D', b'S\0') +
                      c.typed(b'B', bind) + c.typed(b'D', b'P\0') +
                      c.typed(b'E', b'\0' + pack('!I', 0)) + c.typed(b'S'))
    messages = c.read_until_ready(test.sock)
    assert [kind for kind, _ in messages] == [b'1', b't', b'T', b'2', b'T', b'D', b'C', b'Z'], messages
    fields = c.row_description_fields([messages[2]])
    assert fields[0][1] > 0 and fields[0][1] == fields[1][1], fields
    assert fields == [(b'used', fields[0][1], 3, 16, 1, -1, 0),
                      (b'high', fields[0][1], 1, 20, 8, -1, 0)], fields
    assert c.row_description_fields([messages[4]]) == [f[:-1] + (1,) for f in fields], messages
    assert c.data_row_values(messages) == [[b'\x01', pack('!q', 30)]], messages
    test.query("SELECT oid FROM pg_class WHERE relname='sr_read'", [[str(fields[0][1])]], [26])


def check_bounds(test):
    # A reservation can only end on an actual element of the progression.
    # ALTER invalidates the cache and starts at that endpoint plus the new step.
    cases = [
        ('START 1 INCREMENT 4 MAXVALUE 10 CACHE 5', 1, 9, 1),
        ('START -1 INCREMENT -4 MINVALUE -10 CACHE 5', -1, -9, -1),
        ('START 9223372036854775802 INCREMENT 4 CACHE 3', 9223372036854775802, 9223372036854775806, 1),
        ('START -9223372036854775802 INCREMENT -4 MINVALUE -9223372036854775808 CACHE 3',
         -9223372036854775802, -9223372036854775806, -1),
        ('START 2 INCREMENT 3 MAXVALUE 10 CYCLE CACHE 7', 2, 8, 1),
    ]
    for options, first, last, step in cases:
        test.query('CREATE SEQUENCE sr_bound ' + options)
        test.query("SELECT nextval('sr_bound')", [[str(first)]], [20])
        test.query('SELECT last_value,is_called FROM sr_bound', [[str(last), 't']], [20, 16])
        test.query('ALTER SEQUENCE sr_bound INCREMENT BY ' + str(step))
        test.query("SELECT nextval('sr_bound')", [[str(last + step)]], [20])
        test.query('DROP SEQUENCE sr_bound')


def check_catalog(test, name):
    # The generator's AS type does not narrow the sequence row.
    test.query(f"SELECT relnatts,relkind FROM pg_class WHERE oid='{name}'::regclass",
               [['3', 'S']], [21, 18])
    test.query("SELECT attname,attnum,atttypid,attlen,attbyval,attalign,attstorage,attnotnull,"
               "attidentity,attgenerated,attcollation,atttypmod,attstattarget FROM pg_attribute "
               f"WHERE attrelid='{name}'::regclass AND attnum>0 ORDER BY attnum",
               [['last_value', '1', '20', '8', 't', 'd', 'p', 't', '', '', '0', '-1', None],
                ['log_cnt', '2', '20', '8', 't', 'd', 'p', 't', '', '', '0', '-1', None],
                ['is_called', '3', '16', '1', 't', 'c', 'p', 't', '', '', '0', '-1', None]],
               [19, 21, 26, 21, 16, 18, 18, 16, 18, 18, 26, 23, 21])
    test.query("SELECT count(*) FROM pg_attribute a JOIN pg_class c ON a.attrelid=c.oid "
               f"WHERE c.oid='{name}'::regclass AND a.attnum>0", [['3']], [20])


def main():
    test = Review('sequence_relation')
    q = test.query
    role = 'sr_reader_' + uuid.uuid4().hex[:12]
    read = 'SELECT last_value,is_called FROM sr_read'
    try:
        q('CREATE SEQUENCE sr_read START 21 INCREMENT 3 CACHE 4')
        check_catalog(test, 'sr_read')
        q('SELECT * FROM sr_read', [['21', '0', 'f']], [20, 20, 16])
        q(read, [['21', 'f']], [20, 16])
        q('SELECT * FROM sr_read LIMIT 0', [], [20, 20, 16])
        q('SELECT v,b FROM sr_read AS s(v,c,b)', [['21', 'f']], [20, 16])
        q('SELECT count(*) FROM sr_read WHERE is_called', [['0']], [20])
        q("SELECT nextval('sr_read')", [['21']], [20])
        # The durable cache covers 21, 24, 27 and 30. Reading it must
        # neither consume another value nor discard the reservation.
        q(read, [['30', 't']], [20, 16])
        check_binary(test)
        test.parameter('SELECT is_called FROM sr_read WHERE last_value=$1',
                       ['30'], [20], [['t']], [16])
        q("SELECT nextval('sr_read')", [['24']], [20])
        q(read, [['30', 't']], [20, 16])
        q('SELECT last_value FROM sr_read WHERE is_called', [['30']], [20])
        q('SELECT a.last_value,b.is_called FROM sr_read a JOIN sr_read b '
          'ON a.last_value=b.last_value', [['30', 't']], [20, 16])
        q('SELECT missing FROM sr_read', state='42703')
        q('SELECT * FROM sr_read FOR UPDATE', state='42809')
        q('SELECT * FROM sr_read FOR SHARE', state='42809')
        q('CREATE ROLE ' + role)
        q('GRANT USAGE ON SEQUENCE sr_read TO ' + role)
        q('SET ROLE ' + role)
        q(read, state='42501')
        q(read + ' LIMIT 0', state='42501')
        q('RESET ROLE')
        q('REVOKE USAGE ON SEQUENCE sr_read FROM ' + role)
        q('GRANT SELECT ON SEQUENCE sr_read TO ' + role)
        q('SET ROLE ' + role)
        q(read, [['30', 't']], [20, 16])
        q('RESET ROLE')
        q('REVOKE SELECT ON SEQUENCE sr_read FROM ' + role)
        q('SET ROLE ' + role)
        q(read, state='42501')
        q('RESET ROLE')
        q('CREATE SCHEMA sr_other')
        q('CREATE SEQUENCE sr_other.sr_read START 7')
        q('SET search_path TO sr_other,public')
        q(read, [['7', 'f']], [20, 16])
        q('SELECT last_value FROM public.sr_read', [['30']], [20])
        # Resolve the grantee's target once in the grantor's search path.
        # Even an identical public name must not inherit this grant.
        q('GRANT USAGE ON SCHEMA sr_other TO ' + role)
        q('GRANT SELECT ON SEQUENCE sr_read TO ' + role)
        q('SET ROLE ' + role)
        q('SELECT last_value FROM sr_other.sr_read', [['7']], [20])
        q('SELECT last_value FROM public.sr_read', state='42501')
        q('RESET ROLE')
        q('ALTER SEQUENCE sr_other.sr_read RENAME TO renamed')
        q('SET ROLE ' + role)
        q('SELECT last_value FROM sr_other.renamed', [['7']], [20])
        q('RESET ROLE')
        q('DROP SEQUENCE sr_other.renamed')
        q('CREATE SEQUENCE sr_other.renamed START 9')
        q('SET ROLE ' + role)
        q('SELECT last_value FROM sr_other.renamed', state='42501')
        q('RESET ROLE')
        q('REVOKE USAGE ON SCHEMA sr_other FROM ' + role)
        q('DROP ROLE ' + role)
        q('RESET search_path')
        q('CREATE TEMP SEQUENCE sr_read START 55')
        check_catalog(test, 'pg_temp.sr_read')
        q(read, [['55', 'f']], [20, 16])
        q('SELECT last_value FROM public.sr_read', [['30']], [20])
        q('DROP SEQUENCE pg_temp.sr_read')
        q('ALTER SEQUENCE sr_read RESTART WITH 101')
        q(read, [['101', 'f']], [20, 16])
        q('BEGIN')
        q('ALTER SEQUENCE sr_read RESTART WITH 701')
        q(read, [['701', 'f']], [20, 16])
        q('ROLLBACK')
        if test.server:
            test.runner.restart_ours_after_crash(test.server, test.client)
            test.sock = test.server['sock']
        q(read, [['101', 'f']], [20, 16])
        q("SELECT nextval('sr_read')", [['101']], [20])
        check_catalog(test, 'public.sr_read')
        q(read, [['110', 't']], [20, 16])
        q('DROP SEQUENCE sr_read')
        q(read, state='42P01')
        q('CREATE TABLE sr_read(last_value bigint,is_called boolean)')
        q(read, [], [20, 16])
        q('DROP TABLE sr_read')
        q('DROP SEQUENCE sr_other.renamed')
        q('DROP SCHEMA sr_other')
        check_bounds(test)
        q('CREATE SEQUENCE sr_limit START 2 MAXVALUE 2')
        q("SELECT nextval('sr_limit')", [['2']], [20])
        # The first call exhausted the sequence. Runtime failure follows
        # RowDescription, while a missing sequence literal fails before it.
        for sql, labels, oids, state in [
            ("SELECT nextval('sr_limit')", ['nextval'], [20], '2200H'),
            ("SELECT 1 AS id,nextval('sr_limit')+1 AS n", ['id', 'n'], [23, 20], '2200H'),
            ("SELECT nextval('sr_nonexistent') WHERE true", [], [], '42P01'),
        ]:
            messages = test.client.simple_query(test.sock, sql)
            result = test.runner.decode_wire_result(messages, include_types=True)
            expected = ([b'T'] if labels else []) + [b'E', b'Z']
            actual = ([k for k, _ in messages], result[0], result[1], result[3], result[4], result[5])
            wanted = (expected, [], state, labels, None, oids)
            test.record(sql, actual == wanted, actual, wanted)
        q('DROP SEQUENCE sr_limit')
        q('CREATE SEQUENCE sr_small AS smallint START 3')
        check_catalog(test, 'sr_small')
        q('ALTER SEQUENCE sr_small RENAME TO sr_renamed')
        check_catalog(test, 'sr_renamed')
        q('DROP SEQUENCE sr_renamed')
        q('CREATE TABLE sr_identity(id integer GENERATED ALWAYS AS IDENTITY)')
        check_catalog(test, 'sr_identity_id_seq')
        q('DROP TABLE sr_identity')
        q("SELECT count(*) FROM pg_class WHERE relname='sr_identity_id_seq'", [['0']], [20])
        test.complete(135)
    finally:
        test.close()


if __name__ == '__main__':
    main()
